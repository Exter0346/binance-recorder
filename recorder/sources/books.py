"""Order books of Binance: the stream of changes plus REST snapshots, and proof that one fits the other."""
from __future__ import annotations

import asyncio
import json
from collections import defaultdict
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING

from ..codes import Action, Trouble
from ..config import (
    HEAL_EVERY_S,
    HEAL_MAX_S,
    HELD_MAX,
    LAG_EVERY_MAX_S,
    LAG_EVERY_S,
    LAG_HOLD_S,
    LAG_S,
    OFFLINE_S,
    PAIR_SILENCE_S,
    PAIRS_PER_CONN,
    SILENCE_S,
    SNAP_EVERY_S,
    SNAP_NARROW,
    SNAP_NARROW_EVERY_S,
    SURE_MS,
    SWAP_MAX_S,
    SWAPS_MAX,
)
from ..connection import Conn, Line
from .base import Source

if TYPE_CHECKING:
    from ..engine import Recorder


class Pair:
    """State of the order book recording of one pair."""

    def __init__(self, sym: str, idx: int, now: float):
        self.sym, self.idx = sym, idx
        self.last_u = self.last_E = None            # the last book event recorded
        self.chain_pu = None                        # pu of the first event of the unbroken chain; None: no chain yet
        self.chain_t = now
        self.need = "start"                         # why a snapshot is needed; None: it is not
        self.wait = None                            # a snapshot waiting for an event with u >= lid: (recv_ms, reason, snapshot)
        self.synced = False                         # there is a valid snapshot for the current chain
        self.next_snap = None
        self.retry_at = 0.0
        self.snap_failed = False
        self.seen = now
        self.dead = False                           # delisted
        self.line: Line | None = None
        self.heal_at, self.heal_wait = 0.0, HEAL_EVERY_S    # when the connection may be replaced again because this pair is silent
        self.oi_miss = 0
        self.mark_E, self.mark_seen = 0, now


class Books(Source):
    """Order books. Futures rule: pu of an event equals u of the previous one. Spot has no pu, but there U = previous u + 1, so
    U - 1 plays the part of pu and everything else is the same."""
    same_ms = 0                                                 # how much E of one event may differ between two connections

    def __init__(self, rec: Recorder):
        super().__init__(rec)
        self.pairs: dict[str, Pair] = {}
        self.updates = self.snaps = self.snaps_bad = 0
        self.lag_said = 0.0
        self.depth, self.snap = f"{self.key}/depth", f"{self.key}/snap"
        self.snap_pool = ThreadPoolExecutor(1)
        self.checked = -1e9                                     # when we last asked whether the silent pairs are trading
        self.checking = self.check_failed = False

    def open_books(self, syms: Sequence[str], name: str, url: str) -> None:
        now = self.now()
        self.pairs = {s: Pair(s, i, now) for i, s in enumerate(syms)}
        n = -(-len(syms) // PAIRS_PER_CONN)
        for i in range(n):                              # the big pairs lead the list: deal them out to different connections
            group = syms[i::n]
            streams = [s.lower() + "@depth@100ms" for s in group]
            self.lines.append(Line(self, f"{name}{i + 1}", url, streams, self.on_depth, group, SILENCE_S))
            for s in group:
                self.pairs[s].line = self.lines[-1]

    def live(self, now: float) -> tuple[list[Pair], list[Pair], float]:
        """-> (pairs not delisted, those of them that are connected, seconds without a change for any pair)."""
        alive = [p for p in self.pairs.values() if not p.dead]
        silent = now - max((p.seen for p in alive), default=self.t0)
        return alive, [p for p in alive if silent <= OFFLINE_S and now - p.seen < PAIR_SILENCE_S and not p.line.down], silent

    # ---------------------------------------------------------------- receiving
    def on_depth(self, conn: Conn, raw: str) -> None:
        recv_ms = self.clock.ms()
        conn.sure = conn.sure or recv_ms + SURE_MS              # the first message: the subscription to all pairs is in effect
        msg = json.loads(raw)
        d = msg.get("data")
        if d is None:
            return self.reply(conn, msg)
        if d.get("e") == "serverShutdown":                      # spot says so minutes before closing: replace it without a gap
            self.event("NOTICE", f"{conn.line.name}: {d}")
            if conn is conn.line.cur:
                conn.line.replace("announced server shutdown")
            return
        sym = d["s"]
        p = self.pairs[sym]
        if not self.main:
            d["pu"] = d["U"] - 1
        conn.E = max(conn.E, d["E"])
        new = conn.line.new
        if new is None or new is conn or new.sure and d["E"] > new.sure:
            conn.got.add(sym)
        if conn.joined is not None and sym not in conn.joined:
            if p.last_u is not None and d["pu"] > p.last_u:     # the new connection is ahead of the old one, which will catch up
                conn.held.setdefault(sym, []).append((recv_ms, d["pu"], raw))
                conn.held_n += 1
                return
            conn.joined.add(sym)
        self.accept(p, recv_ms, d)
        if new and new is not conn and sym in new.held and new.held[sym][0][1] <= p.last_u:
            self.release(new, sym)

    def release(self, conn: Conn, sym: str) -> None:
        """Record the held events of a pair, each with its own arrival time. A bad one must not take the others down with it."""
        conn.joined.add(sym)
        for recv_ms, pu, raw in conn.held.pop(sym):
            conn.held_n -= 1
            try:
                self.accept(self.pairs[sym], recv_ms, {**json.loads(raw)["data"], "pu": pu})
            except Exception as e:
                self.bad_message(conn.line, e, raw)

    # ---------------------------------------------------------------- lateness
    def lag(self, conn: Conn) -> float:
        """How many seconds the data of the connection is late (silence is lateness too)."""
        return (self.clock.ms() - conn.E) / 1000 if conn.E else 0

    def overlapped(self, cur: Conn, new: Conn) -> bool:
        """The old connection may be late but delivers everything in order. So it is closed only when it has reached events which
        the new one delivers for sure. The limits are for an old one that has stalled: the gap is then only what it had not
        delivered before the new one began."""
        if not cur.line.syms:                                   # mark price and liquidations
            return super().overlapped(cur, new)
        now = self.now()
        if now - new.born > SWAP_MAX_S or new.held_n > HELD_MAX or now - cur.rx > PAIR_SILENCE_S:
            return True
        return now - new.born > 3 and new.sure and cur.E >= new.sure and cur.got <= new.joined

    def verdict(self, cur: Conn, new: Conn, gaps: int) -> str:
        if not cur.line.syms:
            return ""
        broke = cur.task.done()
        self.reconnects += broke
        start = new.sure - SURE_MS if new.sure else self.clock.ms()
        return ((f"; the old one broke off ({cur.why})" if broke else "") +
                (f", the old one did not reach the start of the new one: gap of about {(start - cur.E) / 1000:.1f} s" if cur.E < start else
                 f", gaps in pairs: {gaps}" if gaps else ", no loss"))

    async def lag_loop(self) -> None:
        """Replace a connection whose data is late: if it broke off, everything still on its way would be lost. If most of them
        are late, the PC's own line is busy and more connections would only add to the load."""
        while True:
            t = self.now()
            await asyncio.sleep(1)
            now = self.now()
            if now - t > 3:                                     # the process itself stood still: let it read what has arrived
                continue
            bad, late = 0, []
            lines = [line for line in self.lines if line.syms]
            for line in lines:
                conn = line.cur
                lag = self.lag(conn) if conn else LAG_S         # no connection is a bad connection too
                bad += lag > LAG_S / 2
                if conn:
                    conn.late = (conn.late or now) if lag > LAG_S else None
                    if conn.late and now - conn.late >= LAG_HOLD_S and now >= line.lag_at and not line.swapping():
                        late.append((lag, line))
            if late and 2 * bad > len(lines):
                if now >= self.lag_said:
                    self.lag_said = now + 600
                    self.event("LAG", f"most connections are late: {bad} of {len(lines)}, not replacing them")
                continue
            for lag, line in sorted(late, key=lambda x: -x[0]):
                if sum(x.swapping() and not (x.new and x.new.task.done()) for s in self.rec.sources.values() for x in s.lines) >= SWAPS_MAX:
                    break
                if now >= line.lag_at + LAG_EVERY_MAX_S:        # it has been calm for a long time
                    line.lag_wait = LAG_EVERY_S
                line.lag_at, line.lag_wait = now + line.lag_wait, min(line.lag_wait * 2, LAG_EVERY_MAX_S)
                line.cur.rotate_at, line.cur.by_lag, line.cur.swap = now, True, f"data was {lag:.1f} s late"
                self.event("LAG", f"{line.name}: data is {lag:.1f} s late, opening a replacement")

    # ---------------------------------------------------------------- the chain of events
    def accept(self, p: Pair, recv_ms: int, d: dict) -> None:
        u, pu, E = d["u"], d["pu"], d["E"]
        if p.last_u is not None:
            if u <= p.last_u and E <= p.last_E + self.same_ms:  # the same event from the second connection
                return
            if pu != p.last_u:
                self.gaps += 1
                p.heal_wait = HEAL_EVERY_S                      # data was really lost, it was not just a pair without trades
                detail = "pu != u of the previous event" if self.main else "U != u of the previous event + 1"
                self.event("GAP", detail, p.sym, p.last_u, pu, u)
                self.broken(p, p.need or "gap")
        now = self.now()
        if p.chain_pu is None:
            p.chain_pu, p.chain_t = pu, now
        p.last_u, p.last_E, p.seen, p.dead = u, E, now, False
        self.updates += 1
        self.rec.buf[self.depth].append((p.sym, recv_ms, d))
        if p.wait and u >= p.wait[2]["lastUpdateId"]:
            self.settle(p, True)

    def broken(self, p: Pair, reason: str) -> None:
        """The chain of events is broken: a new snapshot is needed."""
        if p.wait:
            self.settle(p, False)
        p.chain_pu, p.synced, p.need = None, False, reason

    def lost(self, line: Line, conn: Conn) -> None:
        super().lost(line, conn)
        if line.syms:
            self.event("RECONNECT", f"{line.name} (depth): {','.join(line.syms)}")
            for s in line.syms:
                self.broken(self.pairs[s], "reconnect")

    # ---------------------------------------------------------------- snapshots
    def snap_request(self, sym: str) -> tuple[str, int]:
        """-> (path, weight)."""
        raise NotImplementedError

    async def snap_loop(self) -> None:
        while True:
            await asyncio.sleep(0.2)
            now = self.now()
            free = [p for p in self.pairs.values() if p.chain_pu is not None and not p.wait and not p.dead and now >= p.retry_at]
            p = next((p for p in free if p.need and now - p.chain_t >= 1), None)
            if p is None:
                due = [p for p in free if p.synced and now >= p.next_snap]
                if not due:
                    continue
                p = min(due, key=lambda p: p.next_snap)
            path, weight = self.snap_request(p.sym)
            await self.spend(weight)
            await self.snapshot(p, p.need or "periodic", path)

    async def snapshot(self, p: Pair, reason: str, path: str) -> None:
        try:
            r = await self.rest(path, self.snap_pool)
            snap = json.loads(r.body)
        except Exception as e:
            p.retry_at = self.now() + 5
            if not p.snap_failed:
                self.event("SNAP_FAIL", repr(e)[:300], p.sym)
                self.trouble(Trouble.SNAPSHOT_FAILED, pair=p.sym)
            p.snap_failed = True
            return
        p.snap_failed = False
        lid = snap["lastUpdateId"]
        p.wait = (self.clock.at(r.received), reason, snap)
        if p.chain_pu is None:
            self.settle(p, False)
        elif lid <= p.last_u:
            self.settle(p, lid >= p.chain_pu)
        # otherwise the snapshot is newer than the events received: the first event with u >= lid decides whether it is valid

    def settle(self, p: Pair, valid: bool) -> None:
        """A snapshot is valid if it falls inside the recorded unbroken chain: pu <= lid <= u of one of the events."""
        recv_ms, reason, snap = p.wait
        p.wait, now = None, self.now()
        self.rec.buf[self.snap].append((p.sym, recv_ms, reason, valid, snap))
        self.snaps += 1
        if valid:
            period = SNAP_EVERY_S
            if snap["bids"] and snap["asks"]:
                best, low, high = (float(x[0]) for x in (snap["bids"][0], snap["bids"][-1], snap["asks"][-1]))
                if min(best - low, high - best) < SNAP_NARROW * best:
                    period = min(period, SNAP_NARROW_EVERY_S)
            first = p.next_snap is None                         # the first periodic snapshots are spread over time
            p.next_snap = now + (min(period, SNAP_EVERY_S * (p.idx + 1) / len(self.pairs)) if first else period)
            p.synced, p.need = True, None
        else:
            self.snaps_bad += 1
            p.need, p.retry_at = p.need or "resync", now + 1

    # ---------------------------------------------------------------- watchdog
    async def trading(self, syms: list[str]) -> set[str]:
        """Which of the pairs are still trading."""
        raise NotImplementedError

    def silent(self, now: float) -> list[Pair]:
        return [p for p in self.pairs.values() if not p.dead and now - p.seen > PAIR_SILENCE_S and now >= p.heal_at and not p.line.new]

    async def look(self, now: float) -> None:
        if not self.checking and now - self.checked > 60 and (silent := self.silent(now)):
            self.checked, self.checking = now, True
            self.spawn(self.check_silent([p.sym for p in silent]))

    async def check_silent(self, syms: list[str]) -> None:
        """A task of its own: the request may have to wait out a REST ban, and the watchdog must not."""
        try:
            ok = await self.trading(syms)
            self.check_failed = False
        except Exception as e:
            if not self.check_failed:
                self.event("REF_FAIL", f"cannot check whether silent pairs are trading, retrying: {e!r}"[:300])
            self.check_failed = True
            return
        finally:
            self.checking = False
        now = self.now()
        self.heal([p for p in self.silent(now) if p.sym in syms], ok, now)      # some may have come back meanwhile

    def heal(self, silent: list[Pair], ok: set[str], now: float) -> None:
        """Silent pairs: mark the delisted ones; for the others replace the connection if it has been up for a while."""
        lines = defaultdict(list)
        for p in silent:
            line = p.line
            if p.sym not in ok:
                p.dead = True
                self.event("DELISTED", "the pair is no longer trading", p.sym)
            elif line.cur and now - line.cur.born > PAIR_SILENCE_S and now >= line.heal_at:
                lines[line].append(p.sym)
                p.heal_at, p.heal_wait = now + p.heal_wait, min(p.heal_wait * 2, HEAL_MAX_S)
            else:
                p.heal_at = now + PAIR_SILENCE_S
        for line, syms in lines.items():
            self.event("PAIR_SILENT", f"{line.name}: no changes for more than {PAIR_SILENCE_S} s: {','.join(syms)}, "
                                      "replacing the connection")
            self.trouble(Trouble.PAIRS_SILENT, Action.REPLACING_CONNECTION, pairs=syms[:3])
            line.replace("replaced after silence")


def binance_row(s: dict) -> tuple:
    """A contract from exchangeInfo of Binance -> a row of REF_COLUMNS."""
    f = {x["filterType"]: x for x in s["filters"]}
    price, lot = f.get("PRICE_FILTER", {}), f.get("LOT_SIZE", {})
    return (s["symbol"], s["status"], s.get("contractType"), s["baseAsset"], s["quoteAsset"], s.get("marginAsset"),
            price.get("tickSize"), lot.get("stepSize"), lot.get("minQty"), None, None, None, None, s.get("onboardDate"))

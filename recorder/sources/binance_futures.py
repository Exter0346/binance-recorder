"""Binance USDⓈ-M futures: the main source. Books, mark price, open interest, liquidations and the choice of pairs."""
from __future__ import annotations

import asyncio
import json
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING
from urllib.parse import quote

from ..codes import Action, Note, Problem, SourceCode, State, Trouble
from ..config import (
    FUTURES,
    LIQ_PING_TIMEOUT_S,
    LIQ_SILENCE_S,
    PAIR_SILENCE_S,
    PAIRS_FILE,
    PAIRS_HEADER,
    RETRY_MAX_S,
    SEED_PAIRS,
    SILENCE_S,
    SNAP_WEIGHT,
    WS_DEPTH,
    WS_MARKET,
)
from ..connection import Conn, Line
from ..net import NETWORK_ERRORS, explain
from ..tables import LIQ_COLUMNS
from .books import Books, Pair, binance_row

if TYPE_CHECKING:
    from ..engine import Recorder


class Futures(Books):
    """The main source: the recording as a whole starts, reports trouble and counts pairs by it."""
    key, main, retry_max = FUTURES, True, RETRY_MAX_S
    time_api = "/fapi/v1/time", lambda d: d["serverTime"] * 1_000_000

    def __init__(self, rec: Recorder):
        super().__init__(rec)
        self.oi_pool = ThreadPoolExecutor(3)                    # open interest: does not wait for snapshots
        self.oi_busy = self.oi_count = 0
        self.oi_bad: list[str] = []                             # pairs without open interest five times in a row
        self.oi_error = ""                                      # why the latest measurement failed
        self.quotes = (-1e9, {})                                # (when, prices of all pairs)
        self.liq: Line | None = None
        self.mark: Line | None = None
        self.listed: dict[str, tuple[str, str]] = {}            # perpetual contracts trading now: (coin, quote currency)

    # ---------------------------------------------------------------- the list of pairs
    async def instruments(self) -> list[tuple]:
        await self.spend(1)
        rows = self.parsed(json.loads((await self.rest("/fapi/v1/exchangeInfo", packed=True)).body)["symbols"], binance_row)
        self.listed = {sym: (base, quote_) for sym, status, kind, base, quote_, *_ in rows
                       if status == "TRADING" and kind in ("PERPETUAL", "TRADIFI_PERPETUAL")}
        return rows

    async def trading(self, _=None) -> set[str]:
        """All pairs trading now."""
        await self.load_ref()
        return {s for s, (_, quote_) in self.listed.items() if quote_ == "USDT"}

    async def prices(self) -> dict[str, float]:
        """The latest prices of all Binance pairs: they verify that a contract of another exchange is the same coin."""
        if self.now() - self.quotes[0] > 60:
            await self.spend(2)
            rows = json.loads((await self.rest("/fapi/v1/ticker/price", packed=True)).body)
            self.quotes = self.now(), {r["symbol"]: float(r["price"]) for r in rows}
        return self.quotes[1]

    async def choose_pairs(self, count: int) -> list[str]:
        """The first count pairs of pairs.txt that are trading, topped up with the most traded ones."""
        ok = await self.trading()

        async def top():
            await self.spend(40)
            rows = json.loads((await self.rest("/fapi/v1/ticker/24hr")).body)
            return [r["symbol"] for r in sorted(rows, key=lambda r: -float(r["quoteVolume"]))
                    if r["symbol"] in ok and r["symbol"].isascii()]

        if not PAIRS_FILE.exists():
            syms = SEED_PAIRS + [s for s in await top() if s not in SEED_PAIRS]
            PAIRS_FILE.write_text(PAIRS_HEADER + "\n".join(syms[:100]) + "\n", encoding="utf-8-sig")
        text = PAIRS_FILE.read_text(encoding="utf-8-sig", errors="replace")
        listed = [s.upper() for line in text.splitlines() for s in line.split("#")[0].replace(",", " ").split()]
        listed = list(dict.fromkeys(listed))
        good = [s for s in listed if s in ok][:count]
        bad = [s for s in listed[:count] if s not in ok]
        notes = []
        if bad:
            notes.append(dict(code=Note.PAIRS_NOT_TRADING, pairs=bad[:8], more=max(0, len(bad) - 8)))
        if len(good) < count:
            extra = [s for s in await top() if s not in good][:count - len(good)]
            notes.append(dict(code=Note.PAIRS_ADDED, matched=len(good), added=len(extra)))
            good += extra
        self.rec.notes = notes
        return good

    async def begin(self) -> None:
        """The start: exchange time, the list of pairs, connections. Without internet, keep trying until there is one."""
        while self.clock.rtt is None:                   # clock_loop measures it
            await asyncio.sleep(0.2)
        while True:
            try:
                syms = await self.choose_pairs(self.rec.count)
                break
            except NETWORK_ERRORS as e:
                self.trouble(**explain(e), action=Action.TRYING_AGAIN)
                await asyncio.sleep(3)
        self.event("START", ",".join(syms))
        self.open_books(syms, "depth", WS_DEPTH)
        self.mark = Line(self, "mark", WS_MARKET, [s.lower() + "@markPrice@1s" for s in syms], self.on_mark, silence=SILENCE_S, ping=None)
        self.lines.append(self.mark)
        self.liq = Line(self, "liquidations", WS_MARKET, ["!forceOrder@arr"], self.on_liq, ping=LIQ_PING_TIMEOUT_S)
        self.lines.append(self.liq)
        self.heard = self.now()
        self.rec.state = State.RECORDING
        for job in [line.run for line in self.lines] + [self.snap_loop, self.lag_loop, self.oi_loop, self.watch_loop, self.ref_loop]:
            self.start(job)
        self.rec.ready.set()

    def snap_request(self, sym: str) -> tuple[str, int]:
        return f"/fapi/v1/depth?symbol={quote(sym)}&limit=1000", SNAP_WEIGHT      # some names are not ASCII

    # ---------------------------------------------------------------- mark price and liquidations
    def on_mark(self, conn: Conn, raw: str) -> None:
        recv_ms = self.clock.ms()
        msg = json.loads(raw)
        d = msg.get("data")
        if d is None:
            return self.reply(conn, msg)
        p = self.pairs[d["s"]]
        self.came(conn, p.sym)
        if d["E"] <= p.mark_E:                                  # a repeat from the second connection during a rotation
            return
        row = (p.sym, recv_ms, d["E"], d["p"], d["i"], d["r"], d["T"])
        p.mark_E, p.mark_seen = d["E"], self.now()
        self.rec.buf[f"{FUTURES}/mark"].append(row)

    def on_liq(self, conn: Conn, raw: str) -> None:
        recv_ms = self.clock.ms()
        msg = json.loads(raw)
        d = msg.get("data")
        if d is None:
            return self.reply(conn, msg)
        self.came(conn, "*")
        self.heard = self.now()
        o = d["o"]
        fields = [o.get(k, "") for _, k in LIQ_COLUMNS[FUTURES]]
        self.liquidation(conn, fields, (d["E"], o["T"]), recv_ms, {"SELL": "long", "BUY": "short"}.get(o["S"], ""), o.get("z"))

    # ---------------------------------------------------------------- open interest
    async def oi_loop(self) -> None:
        """Every pair once in 30 s (with more than 100 pairs: 60 s), always in the same seconds of the minute, evenly spread."""
        pairs = list(self.pairs.values())
        n, last = len(pairs), 0
        step = (30 if n <= 100 else 60) / n
        while True:
            slot = int(self.clock.ns() / 1e9 / step) + 1
            if 0 <= last - slot < n:
                slot = last + 1
            last = slot
            await asyncio.sleep(max(0, slot * step - self.clock.ns() / 1e9))
            p = pairs[slot % n]
            if slot % n == 0:
                self.report_oi([p.sym for p in pairs if p.oi_miss >= 5 and not p.dead])
            if p.dead:
                continue
            p.oi_miss += 1
            if self.oi_busy < 3 and self.rest_free():           # too slow: the measurement is skipped, not written in hindsight
                self.oi_busy += 1
                self.spawn(self.oi_one(p))
            elif not self.oi_error:
                self.oi_error = "not requested: earlier requests are still running or requests are paused"

    def report_oi(self, bad: list[str]) -> None:
        """Journal the pairs without open interest whenever the list changes."""
        if bad and bad != self.oi_bad:
            self.event("OI_FAIL", f"no open interest 5 times in a row: {','.join(bad)}; last error: {self.oi_error}")
            self.trouble(Trouble.OPEN_INTEREST_FAILED)
        elif self.oi_bad and not bad:
            self.event("OI_OK", "open interest is coming again")
        self.oi_bad = bad
        if not bad:
            self.oi_error = ""

    async def oi_one(self, p: Pair) -> None:
        try:
            r = await self.rest(f"/fapi/v1/openInterest?symbol={quote(p.sym)}", self.oi_pool)
            d = json.loads(r.body)
            self.rec.buf[f"{FUTURES}/oi"].append((p.sym, d["time"], self.clock.at(r.received), d["openInterest"]))
            self.oi_count += 1
            p.oi_miss = 0
        except Exception as e:                                  # the miss is already counted; report_oi speaks up if it lasts
            self.oi_error = repr(e)[:300]
        finally:
            self.oi_busy -= 1

    # ---------------------------------------------------------------- watchdog
    async def look(self, now: float) -> None:
        liq, mark = self.liq, self.mark
        if liq.cur and now >= liq.heal_at and now - max(self.heard, liq.cur.born) > LIQ_SILENCE_S:
            self.event("LIQ_SILENT", f"no liquidations for {now - self.heard:.0f} s, replacing the connection")
            liq.replace("replaced after silence")
        lost = [p.sym for p in self.pairs.values() if not p.dead and now - p.mark_seen > PAIR_SILENCE_S]
        if lost and mark.cur and now >= mark.heal_at and now - mark.cur.born > PAIR_SILENCE_S:
            self.event("MARK_SILENT", f"no mark price for more than {PAIR_SILENCE_S} s: {','.join(lost)}, replacing the connection")
            mark.replace("replaced after silence")
        await super().look(now)

    # ---------------------------------------------------------------- status
    def problems(self, now: float, alive: list[Pair]) -> list[dict]:
        """What is wrong right now. Computed anew every second, so whatever is cured disappears by itself."""
        out = []
        if now < self.rest_pause:
            out.append(dict(code=Problem.REQUESTS_PAUSED))
        if n := sum(p.snap_failed for p in alive):
            out.append(dict(code=Problem.NO_SNAPSHOTS, pairs=n))
        if self.oi_bad:
            out.append(dict(code=Problem.NO_OPEN_INTEREST))
        if self.mark and (n := sum(now - p.mark_seen > PAIR_SILENCE_S for p in alive)):
            out.append(dict(code=Problem.NO_MARK_PRICE, pairs=n))
        if self.liq and now - self.heard > LIQ_SILENCE_S:
            out.append(dict(code=Problem.NO_LIQUIDATIONS, minutes=int((now - self.heard) // 60)))
        if FUTURES in self.rec.writer.liq_waiting:
            out.append(dict(code=Problem.LIQ_ROWS_WAITING))
        return out

    def health(self, now: float) -> tuple[bool | None, dict]:
        alive, live, _ = self.live(now)
        if self.rec.state == State.STARTING:
            return None, dict(code=SourceCode.CONNECTING)
        ok = len(live) == len(alive) and not self.rec.disk_bad(now)
        return ok, dict(code=SourceCode.PAIRS_LIVE, live=len(live), total=len(self.pairs))

    def state(self, now: float) -> dict:
        ok, view = self.health(now)                             # the details are in the other fields of status.json
        return dict(id=self.key, ok=ok, **view)

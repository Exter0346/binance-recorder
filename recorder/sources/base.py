"""What all sources share: tasks, REST limits, instrument lists, liquidations and the watchdog."""
from __future__ import annotations

import asyncio
import json
import traceback
from collections import deque
from collections.abc import Awaitable, Callable, Coroutine, Iterable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import websockets

from ..codes import Action, SourceCode, Trouble
from ..config import (
    ACK_S,
    EXTRA_CONNECT_MAX_S,
    EXTRA_LIQ_SILENCE_S,
    EXTRA_RETRY_MAX_S,
    HOSTS,
    IP_WEIGHT_PAUSE,
    OFFSET_EVERY_S,
    PING_EVERY_S,
    REF_EVERY_S,
    REF_RETRY_S,
    REST_WEIGHT_MIN,
    SAME_PRICE,
)
from ..connection import Conn, Line
from ..derived import Contract, coin_of, times, utc
from ..net import FETCH_ERRORS, Response, RestError, fetch
from ..tables import REF_COLUMNS, REF_HEADER, csv_line

if TYPE_CHECKING:
    from ..engine import Recorder

Job = Callable[[], Awaitable[None]]


class Source:
    """The section of one exchange: its own connections, request threads and limits. start() restarts a failed task and a message
    that makes no sense goes to events, so trouble here reaches neither the other sources nor the recording as a whole."""
    key = ""
    main = False
    retry_max = EXTRA_CONNECT_MAX_S
    weight_min, ip_pause = REST_WEIGHT_MIN, IP_WEIGHT_PAUSE
    time_api: tuple[str, Callable[[dict], int]]     # path, answer -> exchange time in ns

    def __init__(self, rec: Recorder):
        self.rec, self.clock = rec, rec.clock
        self.exchange, self.market = self.key.split("_")
        self.t0 = self.ok_at = self.heard = self.now()      # ok_at: when everything was last connected
        self.lines: list[Line] = []
        self.tasks: list[asyncio.Task] = []
        self.background: set[asyncio.Task] = set()
        self.connects = deque()
        self.spent = deque()                        # (when, weight) of our own requests, except open interest
        self.ip_weight = (0, 0)                     # (weight of the address, minute of the answer)
        self.rest_pause = 0.0
        self.pool = ThreadPoolExecutor(1 if not self.main else 2)       # requests; a slow exchange occupies only its own threads
        self.failed: set[Job] = set()               # jobs that failed and have not yet run for a minute since
        self.reconnects = self.gaps = 0
        self.known = {}                             # liquidation row -> number of the connection that delivered it
        self.ref: dict[str, Contract] = {}
        self.pairs_of: dict[str, str] = {}          # contract -> Binance pair (verified by price)
        self.ref_at, self.ref_day, self.ref_failed = -1e18, None, False
        self.ref_saved = None                       # key of the instrument list that is on disk
        self.ref_pending: tuple | None = None       # (key, time, text) of the one that is not
        self.ref_saving, self.ref_retry_at = 0, 0.0

    def now(self) -> float:
        return self.rec.loop.time()

    # ---------------------------------------------------------------- events and tasks
    def event(self, kind: str, detail: str = "", sym: str | None = None, prev_u: int | None = None, pu: int | None = None,
              u: int | None = None) -> None:
        self.rec.event(kind, detail, sym, prev_u, pu, u, self.key)

    def trouble(self, code: Trouble, action: Action | None = None, **params) -> None:
        """The latest trouble for status.json. Additional sources show their condition themselves: state()."""
        if self.main:
            self.rec.trouble(code, action, **params)

    def start(self, job: Job) -> None:
        """Run a job until the recorder stops, starting it anew if it fails."""
        async def guard():
            delay = 1
            while True:
                began = self.now()
                fine = self.rec.loop.call_later(60, self.failed.discard, job)
                try:
                    await job()
                    self.failed.discard(job)
                    return
                except Exception as e:
                    self.failed.add(job)
                    self.event("ERROR", traceback.format_exc()[-2000:])
                    self.trouble(Trouble.INTERNAL_ERROR, error=repr(e))
                finally:
                    fine.cancel()
                delay = 1 if self.main or self.now() - began > 60 else min(delay * 2, EXTRA_RETRY_MAX_S)
                await asyncio.sleep(delay)
        self.tasks.append(asyncio.create_task(guard()))

    def spawn(self, coro: Coroutine) -> None:
        """A short task nobody waits for. The event loop keeps only a weak reference to a task, hence the set."""
        task = asyncio.create_task(coro)
        self.background.add(task)
        task.add_done_callback(self.background.discard)

    def bad_message(self, line: Line, e: Exception, raw: str) -> None:
        """A message that cannot be parsed: its beginning goes to events."""
        self.event("MESSAGE_ERROR", f"{line.name}: {e!r}: {raw[:2000]}")

    def lost(self, line: Line, conn: Conn) -> None:
        """The connection of a line broke off."""
        self.reconnects += 1
        self.event("CONN_DISCONNECTED", f"{line.name}: {conn.why}")
        if conn.fault:
            self.trouble(conn.fault, Action.RECONNECTING)
        else:
            self.trouble(Trouble.CONNECTION_DROPPED)

    def close(self, conn: Conn) -> None:
        self.spawn(conn.ws.close())

    def release(self, conn: Conn, sym: str) -> None:
        pass

    # ---------------------------------------------------------------- replacing a connection: old and new run together
    def overlapped(self, cur: Conn, new: Conn) -> bool:
        """The new connection delivers everything the old one delivered in the same time, so the old one can be closed. Counted
        from a second after the subscription was confirmed: before that the new one need not deliver everything, and
        liquidations are rare, there may be none for a minute."""
        now = self.now()
        if not new.sure or now < new.sure:
            cur.got.clear()
            if new.acked and not new.sure:
                new.sure = now + 1
            return False
        return now > new.sure + 60 or now > new.sure + 2 and cur.got <= new.joined

    def lag(self, conn: Conn) -> float:
        return 0

    def verdict(self, cur: Conn, new: Conn, gaps: int) -> str:
        return ""

    # ---------------------------------------------------------------- subscription
    async def before_open(self) -> None:
        pass

    async def subscribe(self, conn: Conn) -> None:
        await conn.ws.send(json.dumps({"method": "SUBSCRIBE", "params": conn.line.streams, "id": 1}))

    def reply(self, conn: Conn, msg: dict) -> None:
        if "error" in msg:
            self.event("SUBSCRIBE_ERROR", f"{conn.line.name}: {msg['error']}")
            conn.drop(Trouble.SUBSCRIPTION_REJECTED, "subscription rejected by the exchange")
        conn.acked = True

    def came(self, conn: Conn, key: str) -> None:
        """The connection delivers data of key: this is how a rotation learns that the new connection has caught up."""
        conn.got.add(key)
        if conn.joined is not None:
            conn.joined.add(key)

    # ---------------------------------------------------------------- REST
    async def rest(self, path: str, pool: ThreadPoolExecutor | None = None, packed: bool = False) -> Response:
        r = await self.rec.loop.run_in_executor(pool or self.pool, fetch, HOSTS[self.key], path, packed)
        self.ip_weight = (int(r.headers.get("x-mbx-used-weight-1m") or 0), self.clock.ms() // 60000)
        if r.status in (403, 418, 429):             # 403: the firewall in front of the exchange, for the same reason
            wait = int(r.headers.get("Retry-After") or 60)
            self.rest_pause = self.now() + wait
            self.event("REST_LIMIT", f"HTTP {r.status}, requests paused for {wait} s")
            self.trouble(Trouble.REQUESTS_LIMITED)
        if r.status != 200:
            body = r.body[:200].decode(errors="replace")
            raise RestError(f"request refused (HTTP {r.status}): {body}", status=r.status, body=body)
        return r

    def rest_free(self) -> bool:
        weight, minute = self.ip_weight
        return self.now() >= self.rest_pause and not (weight > self.ip_pause and minute == self.clock.ms() // 60000)

    async def spend(self, weight: int) -> None:
        """Wait for room in our own weight limit per minute."""
        while True:
            now = self.now()
            while self.spent and now - self.spent[0][0] > 60:
                self.spent.popleft()
            if self.rest_free() and sum(w for _, w in self.spent) + weight <= self.weight_min:
                self.spent.append((now, weight))
                return
            await asyncio.sleep(0.25)

    async def server_time(self) -> tuple[int, int]:
        """-> (RTT in ns, exchange time minus the monotonic counter in ns): the fastest of five measurements, middle of the request."""
        path, value = self.time_api
        best = None
        for _ in range(5):
            await self.spend(1)
            r = await self.rest(path)
            rtt = r.answered - r.sent
            if best is None or rtt < best[0]:
                best = (rtt, value(json.loads(r.body)) - (r.sent + r.answered) // 2)
        return best

    async def offset_loop(self) -> None:
        """The clock of an additional exchange relative to recv_ms goes to events. The exchange's timestamps are not corrected."""
        failed = False
        while True:
            try:
                rtt, base = await self.server_time()
                self.event("CLOCK_OFFSET", f"offset_ms={(base - self.clock.base) / 1e6:+.1f} rtt_ms={rtt / 1e6:.1f}")
                failed = False
            except FETCH_ERRORS as e:
                if not failed:
                    self.event("CLOCK_OFFSET_FAIL", repr(e)[:300])
                failed = True
            await asyncio.sleep(60 if failed else OFFSET_EVERY_S)

    # ---------------------------------------------------------------- instruments
    async def instruments(self) -> list[tuple]:
        """All contracts of the exchange, rows of REF_COLUMNS."""
        raise NotImplementedError

    async def load_ref(self) -> None:
        """The contracts of the exchange go to disk at the start, once per UTC day and whenever something about them has changed."""
        rows = await self.instruments()
        if not rows:
            raise RestError("the exchange sent an empty instrument list", Trouble.INSTRUMENTS_EMPTY)
        us = self.clock.ns() // 1000
        day = f"{datetime(1970, 1, 1) + timedelta(microseconds=us):%Y-%m-%d}"
        units = {}
        for row in rows:
            r = dict(zip(REF_COLUMNS, row))
            units[r["symbol"]] = (r["base"], r["quote"], *self.unit(r))
        await self.match(units, day)
        self.ref = {s: Contract(coin, per, self.pairs_of.get(s, "")) for s, (_, _, coin, per) in units.items()}
        self.ref_at, self.ref_day = self.now(), day
        key = day, tuple((*row, *self.ref[row[0]]) for row in rows)
        if key != self.ref_saved and not (self.ref_pending and key == self.ref_pending[0]):
            text = REF_HEADER + "".join(csv_line([self.exchange, self.market, us // 1000, *row]) for row in key[1])
            self.ref_pending = key, us, text
            self.save_ref()

    def save_ref(self) -> None:
        """Hand the pending instrument list to the writer; ref_loop repeats this until it is on disk."""
        key, us, text = self.ref_pending
        self.ref_saving += 1
        self.ref_retry_at = self.now() + REF_RETRY_S

        def job():
            saved = self.rec.guard_thread(self.rec.writer.save_ref, self.key, us, text, src=self.key)
            self.rec.loop.call_soon_threadsafe(done, saved)

        def done(saved):
            self.ref_saving -= 1
            if saved:
                self.ref_saved = key
                if self.ref_pending and self.ref_pending[0] == key:
                    self.ref_pending = None
        self.rec.pool.submit(job)

    def parsed(self, items: Iterable[dict], parse: Callable[[dict], tuple]) -> list[tuple]:
        """Rows of the instrument list. One that makes no sense must not cancel the others: it is skipped and reported."""
        rows = []
        for x in items:
            try:
                row = parse(x)
                csv_line(row)
                if not all(isinstance(row[i], str) for i in (0, 3, 4)):
                    raise TypeError("no name of the contract or coin")
                rows.append(row)
            except (LookupError, TypeError, ValueError, AttributeError) as e:
                self.event("REF_ROW", f"instrument skipped: {e!r}: {json.dumps(x)}"[:2000])
        return rows

    def unit(self, r: dict) -> tuple[str, str | None]:
        """-> (coin, how much of it is in a unit of quantity). Quantity is in coins of the contract, the multiplier is in its name."""
        coin, many = coin_of(r["base"])
        return coin, many and str(many)

    async def match(self, units: dict[str, tuple], day: str) -> None:
        """The Binance pair of a contract: here, its own name."""
        self.pairs_of = {s: s for s in units}

    async def ref_loop(self) -> None:
        if not self.ref:
            await self.first_ref()
        while True:
            await asyncio.sleep(10)
            if self.ref_pending and not self.ref_saving and self.now() >= self.ref_retry_at:
                self.save_ref()
            day = f"{datetime.fromtimestamp(self.clock.ms() / 1000, UTC):%Y-%m-%d}"
            if self.now() - self.ref_at < REF_EVERY_S[self.key] and day == self.ref_day:
                continue
            try:
                await self.load_ref()
                self.ref_failed = False
            except FETCH_ERRORS as e:
                if not self.ref_failed:
                    self.event("REF_FAIL", f"instrument list not updated, retrying: {e!r}"[:300])
                self.ref_failed = True
                await asyncio.sleep(300)

    async def first_ref(self) -> None:
        """The first instrument list of an additional source: repeat until it arrives."""
        delay = 2
        while True:
            try:
                return await self.load_ref()
            except FETCH_ERRORS as e:
                if not self.ref_failed:
                    self.event("REF_FAIL", f"no instrument list yet, retrying: {e!r}"[:300])
                self.ref_failed = True
                await asyncio.sleep(delay)
                delay = min(delay * 2, EXTRA_RETRY_MAX_S)

    # ---------------------------------------------------------------- liquidations
    def liquidation(self, conn: Conn, fields: list, at: tuple[int, ...], recv_ms: int, position: str, qty: str | None) -> None:
        """fields: values of the exchange in the order of LIQ_COLUMNS, at: its timestamps in the order of LIQ_TIMES, qty: the
        quantity to convert into coins."""
        # A repeat from the second connection is not written; repeats within one connection are the exchange's data and stay
        if self.known.setdefault((*fields, *at), conn.n) != conn.n:
            return
        if len(self.known) > 5000:
            del self.known[next(iter(self.known))]
        c = self.ref.get(fields[0]) or Contract("", None, "")
        row = [self.exchange, self.market, utc(at[0]), *fields, position, c.coin, times(qty, c.per) if c.per else "", c.pair, *at, recv_ms]
        day = f"{datetime(1970, 1, 1) + timedelta(milliseconds=recv_ms):%Y-%m-%d}"      # by arrival, even if the row is late
        try:
            self.rec.liq_buf.append((self.key, day, csv_line(row)))
        except ValueError as e:                     # the other rows of the message are fine
            self.event("MESSAGE_ERROR", f"{conn.line.name}: {e}: {row!r}"[:2000])

    # ---------------------------------------------------------------- watchdog
    def check(self, now: float) -> None:
        """Drop connections without a confirmed subscription or without signs of life; Line will connect again."""
        for line in self.lines:
            for conn in (line.cur, line.new):
                if not conn or conn.task.done():
                    continue
                if not conn.acked and not conn.got and now - conn.born > ACK_S:
                    conn.drop(Trouble.SUBSCRIPTION_UNCONFIRMED, "subscription not confirmed by the exchange")
                elif conn is line.cur and line.new and not line.new.task.done():
                    continue                        # already being replaced: the old one, even if silent now, may still catch up
                elif line.silence and now - conn.rx > line.silence and not (line.syms and all(self.pairs[s].dead for s in line.syms)):
                    conn.drop(Trouble.DATA_STOPPED, "silence")

    async def watch_loop(self) -> None:
        while True:
            t = self.now()
            await asyncio.sleep(5)
            now = self.now()
            if now - t <= 8:
                self.check(now)
                await self.look(now)
            elif self.main:                         # the process itself stood still (sleep, freeze): let it read what has arrived
                self.event("STALL", f"the recorder stood still for about {now - t - 5:.0f} s")

    async def look(self, now: float) -> None:
        """What else to watch every few seconds. Must not wait for the network: check() waits meanwhile."""

    def health(self, now: float) -> tuple[bool | None, dict | None]:
        """-> (is everything connected, what to show). Nothing connected is (False, None): state() finds the words."""
        ok = bool(self.lines) and all(x.cur and x.cur.acked and now - x.cur.rx < x.silence for x in self.lines)
        count = self.rec.writer.liq_day.get((self.key, self.rec.day), 0)
        return ok, dict(code=SourceCode.LIQUIDATIONS, count=count) if ok else None

    def state(self, now: float) -> dict:
        """The source's entry in status.json: ok is True, False or None while still connecting."""
        ok, view = self.health(now)
        gone = now - self.ok_at
        if self.failed:
            ok, view = False, dict(code=SourceCode.TASK_FAILED)
        elif ok:
            self.ok_at = now
        elif ok is False and now < self.rest_pause:
            view = dict(code=SourceCode.RATE_LIMITED)
        elif ok is False and not view:
            if gone < (30 if self.ok_at == self.t0 else 10):
                ok, view = None, dict(code=SourceCode.CONNECTING)
            else:
                view = dict(code=SourceCode.NO_CONNECTION, seconds=int(gone))
        return dict(id=self.key, ok=ok, **view)


class Liquidations(Source):
    """Liquidations of another exchange. The stream is sparse, so the connection is checked by a ping of our own, not by its data."""
    ping = ""
    ref_first = True                                # cannot subscribe without the instrument list

    def __init__(self, rec: Recorder):
        super().__init__(rec)
        self.tried = set()                          # contracts whose price has been compared today

    async def begin(self) -> None:
        await self.rec.ready.wait()
        if self.ref_first:
            await self.first_ref()
        self.assign()
        self.heard = self.now()
        for job in [line.run for line in self.lines] + [self.watch_loop, self.ref_loop, self.offset_loop]:
            self.start(job)

    def assign(self) -> None:
        """Create the lines."""
        raise NotImplementedError

    async def prices(self) -> dict[str, float]:
        raise NotImplementedError

    async def match(self, units: dict[str, tuple], day: str) -> None:
        """The Binance pair: same coin, same quote currency, and the price of one coin agrees, for one name may stand for different
        coins."""
        ours, twice = {}, set()
        for pair, (base, quote) in self.rec.main.listed.items():
            coin, many = coin_of(base)
            if (coin, quote) in ours:
                twice.add((coin, quote))
            ours[coin, quote] = pair, many
        if day != self.ref_day:
            self.tried = set()
        todo = [s for s, (_, quote, coin, _) in units.items() if coin and s not in self.pairs_of and s not in self.tried
                and (coin, quote) in ours and (coin, quote) not in twice]
        if not todo:
            return
        try:
            theirs, binance = await self.prices(), await self.rec.main.prices()
        except FETCH_ERRORS as e:
            self.event("MATCH_FAIL", f"no prices to verify names with, retrying later: {e!r}"[:300])
            return
        for s in todo:
            base, quote, coin, _ = units[s]
            pair, many = ours[coin, quote]
            if s in theirs and binance.get(pair):
                ratio = theirs[s] / coin_of(base)[1] / (binance[pair] / many)
                if abs(ratio - 1) < SAME_PRICE:
                    self.pairs_of[s] = pair
            self.tried.add(s)

    async def look(self, now: float) -> None:
        for line in self.lines:
            for conn in (line.cur, line.new):
                if conn and now - conn.pinged >= PING_EVERY_S:
                    conn.pinged = now
                    self.send(conn, self.ping)
        up = [line for line in self.lines if line.cur and now >= line.heal_at and now - line.cur.born > EXTRA_LIQ_SILENCE_S]
        if up and now - self.heard > EXTRA_LIQ_SILENCE_S:
            self.event("LIQ_SILENT", f"no liquidations for {now - self.heard:.0f} s, replacing the connections")
            for line in up:
                line.replace("replaced after silence")

    def send(self, conn: Conn, text: str) -> None:
        async def go():
            try:
                await asyncio.wait_for(conn.ws.send(text), 10)
            except (OSError, websockets.ConnectionClosed):      # the connection is gone: read() will report it
                pass
        self.spawn(go())

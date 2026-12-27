"""Websocket connections that are replaced without a gap: the new one is opened before the old one is closed."""
from __future__ import annotations

import asyncio
import itertools
import math
import random
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING

import websockets

from .codes import Action, Trouble
from .config import (
    ACK_S,
    CONNECTS_PER_5MIN,
    HEAL_EVERY_S,
    LAG_EVERY_S,
    LAG_S,
    PING_TIMEOUT_S,
    ROTATE_S,
    ROTATE_STEP_S,
)
from .net import SSL, explain

if TYPE_CHECKING:
    from .sources.base import Source

PLANNED = "planned rotation"


class Conn:
    """One websocket connection and what is known about it."""
    numbers = itertools.count()

    def __init__(self, line: Line, ws: websockets.ClientConnection, joined: set | None, now: float):
        self.line, self.ws = line, ws
        self.joined = joined                        # a new connection: what it has already taken over; None: it is the only one
        self.n = next(self.numbers)
        self.task: asyncio.Task | None = None       # reads the messages; done means the connection is gone
        self.rx = self.born = self.pinged = now
        self.rotate_at = self.planned = math.inf    # when to replace it; planned: by schedule, without any trouble
        self.got = set()                            # what the connection has delivered since the replacement began
        self.held = {}                              # events by pair (arrival time, pu, text) that got ahead of the old connection wait here
        self.held_n = 0
        self.E = 0                                  # order books: time of the latest event received
        self.sure = 0                               # from this time on it delivers everything for sure (books: E, others: loop time)
        self.late = None                            # since when its data has been late
        self.acked = False                          # the exchange has confirmed the subscription
        self.asked, self.rejects = {}, 0            # Bybit: subscriptions sent (number -> topics) and how many were rejected
        self.fault: Trouble | None = None           # why it ended, as a code; None: it just broke off
        self.why: str | None = None                 # the same in words, for the journal
        self.swap, self.by_lag = PLANNED, False     # why it is being replaced

    def drop(self, fault: Trouble, why: str) -> None:
        """Give the connection up; Line will notice and connect again."""
        self.fault, self.why = fault, why
        self.ws.transport.abort()


class Line:
    """A group of streams carried by one connection, and during a replacement by two: the old one and the new one."""

    def __init__(self, src: Source, name: str, url: str, streams: list[str], on_msg: Callable[[Conn, str], None],
                 syms: Sequence[str] = (), silence: float | None = None, ping: float | None = PING_TIMEOUT_S):
        self.src, self.name, self.url, self.streams, self.on_msg = src, name, url, streams, on_msg
        self.syms, self.silence = syms, silence     # pairs whose books run here; how many seconds of complete silence mean a break
        self.ping = None if syms else ping          # how many seconds to wait for a pong; None: do not wait
        self.life = ROTATE_S - len(src.lines) * ROTATE_STEP_S
        self.cur: Conn | None = None
        self.new: Conn | None = None
        self.down = False
        self.heal_at = 0.0
        self.lag_at, self.lag_wait = 0.0, LAG_EVERY_S       # when the connection may be replaced for lateness again

    def swapping(self) -> bool:
        return self.new is not None or self.cur is not None and self.cur.rotate_at <= self.src.now()

    def replace(self, why: str) -> None:
        """Replace the connection ahead of schedule, the same way as in a planned rotation: open the new one, then close the old one."""
        self.heal_at = self.src.now() + HEAL_EVERY_S
        if self.cur and not self.new:
            self.cur.rotate_at, self.cur.swap = self.src.now(), why

    async def open(self, joined: set | None = None) -> Conn:
        src = self.src
        await src.before_open()
        while len(src.connects) >= CONNECTS_PER_5MIN and src.now() - src.connects[0] < 300:
            await asyncio.sleep(1)
        src.connects.append(t := src.now())
        while src.now() - src.connects[0] >= 300:
            src.connects.popleft()
        try:
            # The pong queues up behind late data, so for books and mark price a break is recognised by silence only;
            # for liquidations, where silence is normal, we wait for the pong longer
            ws = await websockets.connect(self.url, ssl=SSL, open_timeout=15, close_timeout=3, ping_interval=20,
                                          ping_timeout=self.ping, max_size=2 ** 24, max_queue=1024)
        except OSError as e:
            if not isinstance(e, TimeoutError) and t in src.connects:
                src.connects.remove(t)              # never reached the exchange (no internet): does not count towards its limit
            raise
        conn = Conn(self, ws, joined, src.now())
        try:
            await asyncio.wait_for(src.subscribe(conn), ACK_S)
        except BaseException:
            ws.transport.abort()
            raise
        conn.task = asyncio.create_task(self.read(conn))
        return conn

    async def read(self, conn: Conn) -> None:
        try:
            async for raw in conn.ws:
                conn.rx = self.src.now()
                try:
                    self.on_msg(conn, raw)
                except Exception as e:
                    self.src.bad_message(self, e, raw)
            conn.why = conn.why or f"closed by the exchange ({conn.ws.close_code})"
        except websockets.ConnectionClosed as e:
            conn.why = conn.why or f"{type(e).__name__}: {e}"

    async def run(self) -> None:
        src, delay = self.src, 0.5
        while True:
            try:
                self.cur = await self.open()
            except Exception as e:
                if not self.down:
                    src.event("CONN_FAIL", f"{self.name}: {e!r}, retrying")
                self.down = True
                src.trouble(**explain(e), action=Action.CONNECTING_AGAIN)
                await asyncio.sleep(delay * random.uniform(0.6, 1.0))
                delay = min(delay * 2, src.retry_max)
                continue
            self.down = False
            src.event("CONN_CONNECTED", self.name)
            cur = self.cur
            cur.rotate_at = cur.planned = cur.born + self.life
            while self.cur:
                await self.serve(self.cur)
                cur = self.cur or cur
            src.lost(self, cur)
            delay = 0.5 if src.now() - cur.born > 60 else min(delay * 2, src.retry_max)
            await asyncio.sleep(delay * random.uniform(0.6, 1.0))

    async def serve(self, cur: Conn) -> None:
        """Wait for a break (cur becomes None) or for the time to replace the connection (cur becomes the new one)."""
        src = self.src
        await asyncio.wait({cur.task}, timeout=max(0, min(1, cur.rotate_at - src.now())))     # the time may be brought forward
        if cur.task.done():
            self.cur = None
            return
        if src.now() < cur.rotate_at:
            return
        try:
            new = self.new = await self.open(joined=set())
        except Exception as e:
            self.keep(cur, repr(e))
            return
        cur.got = set()
        while not cur.task.done():                  # if the old one breaks off, only the new one goes on
            if not new.why and src.lag(new) > max(LAG_S, src.lag(cur)):
                new.why = f"the new connection is itself {src.lag(new):.1f} s late"
                src.close(new)
            # Even if the new one has failed, its events are kept until the old one delivers them: it may break off too
            if src.overlapped(cur, new) or new.task.done() and not new.held:
                break
            await asyncio.sleep(0.2)
        self.new = None
        failed = None
        if not cur.task.done():
            failed = new.why or ("the new connection broke off" if new.task.done() else
                                 None if cur.got <= new.joined else "the new connection does not deliver all pairs")
        if failed:
            src.close(new)
            self.keep(cur, failed)
            return
        gaps = src.gaps
        for sym in list(new.held):
            src.release(new, sym)
        new.joined = None
        new.rotate_at = new.planned = new.born + ROTATE_S
        self.cur = new
        src.close(cur)
        src.event("CONN_ROTATED", f"{self.name}: {cur.swap}, both ran together for {src.now() - new.born:.1f} s"
                                  f"{src.verdict(cur, new, src.gaps - gaps)}")

    def keep(self, cur: Conn, why: str) -> None:
        """The replacement failed: stay with the old connection."""
        src = self.src
        src.event("CONN_ROTATE_FAIL", f"{self.name}: {cur.swap}: {why}")
        cur.rotate_at = cur.planned if cur.by_lag else src.now() + 300
        cur.swap, cur.by_lag = PLANNED, False

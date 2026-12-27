"""Bybit: liquidations of all USDT perpetual contracts."""
from __future__ import annotations

import asyncio
import itertools
import json
import re
from collections import defaultdict
from typing import TYPE_CHECKING

from ..codes import Trouble
from ..config import BAN_S, BYBIT, BYBIT_ARGS_MAX, PONG_SILENCE_S, REJECTS_MAX, WS_BYBIT
from ..connection import Conn, Line
from ..net import FETCH_ERRORS, RestError
from ..tables import LIQ_COLUMNS
from .base import Liquidations

if TYPE_CHECKING:
    from ..engine import Recorder


class Bybit(Liquidations):
    """Every contract is a topic of its own to subscribe to, and one bad topic cancels the whole request."""
    key, ping = BYBIT, '{"op":"ping"}'
    time_api = "/v5/market/time", lambda d: int(d["result"]["timeNano"])

    def __init__(self, rec: Recorder):
        super().__init__(rec)
        self.banned = {}                                        # topic rejected by the exchange -> when to try it again
        self.numbers = itertools.count(1)
        self.lock = asyncio.Lock()

    async def api(self, path: str) -> dict:
        d = json.loads((await self.rest(path, packed=True)).body)
        if d.get("retCode") != 0:
            raise RestError(f"request refused ({d.get('retCode')}): {d.get('retMsg')}")
        return d["result"]

    async def instruments(self) -> list[tuple]:
        def row(s):
            lot = s["lotSizeFilter"]
            return (s["symbol"], s["status"], s["contractType"], s["baseCoin"], s["quoteCoin"], s["settleCoin"],
                    s["priceFilter"]["tickSize"], lot["qtyStep"], lot["minOrderQty"], None, None, None, "linear", s["launchTime"])

        rows, cursor = [], ""
        while True:
            page = await self.api("/v5/market/instruments-info?category=linear&limit=1000" + (f"&cursor={cursor}" if cursor else ""))
            rows += [r for r in self.parsed(page["list"], row) if r[2] == "LinearPerpetual" and r[4] == "USDT"]
            cursor = page.get("nextPageCursor")                 # comes URL-encoded already
            if not cursor:
                return rows

    async def prices(self) -> dict[str, float]:
        tickers = await self.api("/v5/market/tickers?category=linear")
        return {r["symbol"]: float(r["markPrice"]) for r in tickers["list"] if r["markPrice"]}

    async def load_ref(self) -> None:
        async with self.lock:
            if self.now() - self.ref_at > 30 or not self.ref:   # two connections open at once: one list is enough for both
                await super().load_ref()
                if self.lines:
                    self.assign()

    async def before_open(self) -> None:
        """The list of contracts is updated before every connection: a delisted one would cancel the whole subscription."""
        try:
            await asyncio.wait_for(self.load_ref(), 20)
        except FETCH_ERRORS:
            pass                                                # no answer from the exchange: subscribe by the previous list

    # ---------------------------------------------------------------- subscription
    @staticmethod
    def length(topics: list[str]) -> int:
        return sum(len(t) + 3 for t in topics)                  # with quotes and a comma

    def assign(self) -> None:
        """Deal the topics out to connections: remove those that have gone, put new ones where there is room and subscribe at once."""
        now = self.now()
        want = {t for t in (f"allLiquidation.{s}" for s in self.ref) if self.banned.get(t, 0) <= now}
        have = {t for line in self.lines for t in line.streams}
        new, gone = sorted(want - have), have - want
        if not self.lines:
            n = max(1, -(-self.length(new) // (BYBIT_ARGS_MAX * 9 // 10)))
            for i in range(n):
                self.lines.append(Line(self, f"bybit{i + 1}", WS_BYBIT, new[i::n], self.on_liq, silence=PONG_SILENCE_S))
            return
        if new or gone:
            self.event("CONTRACTS", " ".join([f"+{t.split('.')[1]}" for t in new] + [f"-{t.split('.')[1]}" for t in sorted(gone)]))
        for line in self.lines:
            line.streams = [t for t in line.streams if t not in gone]
        added = defaultdict(list)
        for t in new:
            line = next((x for x in self.lines if self.length([*x.streams, t]) <= BYBIT_ARGS_MAX), None)
            if line is None:
                line = Line(self, f"bybit{len(self.lines) + 1}", WS_BYBIT, [], self.on_liq, silence=PONG_SILENCE_S)
                self.lines.append(line)
                self.start(line.run)
            line.streams.append(t)
            added[line].append(t)
        for line, topics in added.items():
            for conn in (line.cur, line.new):
                if conn:
                    self.send(conn, self.request(conn, topics))

    def request(self, conn: Conn, topics: list[str]) -> str:
        n = str(next(self.numbers))
        conn.asked[n] = topics
        return json.dumps({"req_id": n, "op": "subscribe", "args": topics})

    async def subscribe(self, conn: Conn) -> None:
        if conn.line.streams:
            await conn.ws.send(self.request(conn, list(conn.line.streams)))
        else:
            conn.acked = True

    def reply(self, conn: Conn, msg: dict) -> None:
        if msg.get("ret_msg") == "pong":
            return
        if msg.get("op") != "subscribe":
            raise ValueError("unknown reply of the exchange")
        topics = conn.asked.pop(msg.get("req_id"), [])
        if msg.get("success"):
            conn.acked = True
            return
        text = str(msg.get("ret_msg"))
        self.event("SUBSCRIBE_ERROR", f"{conn.line.name}: {text}")
        bad = re.search(r"topic:([^,\s]+)", text)
        if not bad or bad[1] not in topics or conn.rejects >= REJECTS_MAX:
            conn.drop(Trouble.SUBSCRIPTION_REJECTED, "subscription rejected by the exchange")
            return
        conn.rejects += 1
        rest = [t for t in topics if t != bad[1]]
        if "already" not in text:
            self.banned[bad[1]] = self.now() + BAN_S
            conn.line.streams = [t for t in conn.line.streams if t != bad[1]]
        if rest:
            self.send(conn, self.request(conn, rest))
        else:
            conn.acked = True

    # ---------------------------------------------------------------- receiving
    def on_liq(self, conn: Conn, raw: str) -> None:
        recv_ms = self.clock.ms()
        msg = json.loads(raw, parse_float=str)
        if "topic" not in msg:
            return self.reply(conn, msg)
        rows = [([x[k] for _, k in LIQ_COLUMNS[BYBIT]], (int(msg["ts"]), int(x["T"]))) for x in msg["data"]]
        self.came(conn, "*")
        self.heard = self.now()
        for fields, at in rows:                                 # S is the side of the position: Buy means a long was liquidated
            self.liquidation(conn, fields, at, recv_ms, {"Buy": "long", "Sell": "short"}.get(fields[1], ""), fields[2])

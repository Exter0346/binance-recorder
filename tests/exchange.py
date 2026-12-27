"""Simulated exchanges with real order books, and the network between them and the recorder.

An exchange remembers its own book after every message it has sent, so a recording is compared with the truth and not with
another copy of the recorder's logic.
"""
import asyncio
import itertools
import json
import random
import socket
from bisect import bisect_right
from concurrent.futures import Future
from decimal import Decimal
from types import SimpleNamespace
from typing import NamedTuple
from urllib.parse import parse_qsl, urlsplit

import websockets

from recorder.config import HOSTS, WS_BYBIT, WS_DEPTH, WS_MARKET, WS_OKX, WS_SPOT
from recorder.net import Response

START_MS = 1_767_225_480_000            # 2025-12-31 23:58:00 UTC: a recording soon crosses an hour, a day and a year
LOOP_START = 1000.0                     # what loop.time() shows at that moment


# ---------------------------------------------------------------------------------------------------- one order book
class Moment(NamedTuple):
    """The book right after a message; number 0 is the book before the first one."""
    E: int
    u: int
    bids: dict[Decimal, Decimal]
    asks: dict[Decimal, Decimal]
    message: dict | None


class Market:
    """The book of one pair as the exchange has it."""

    def __init__(self, sym: str, price: str, pdp: int, qdp: int, spot: bool = False):
        self.sym, self.price, self.pdp, self.qdp, self.spot = sym, Decimal(price), pdp, qdp, spot
        self.rng = random.Random(f"{sym} {spot}")
        self.u = self.rng.randrange(10 ** 9, 10 ** 10)
        self.active = True
        self.view = {}                                  # which moment REST shows: arguments of snapshot()
        bids, asks = ({self.at_distance(sign, i): self.quantity() for i in range(1, 41)} for sign in (-1, 1))
        self.log = [Moment(0, self.u, bids, asks, None)]

    def at_distance(self, sign: int, ticks: int) -> Decimal:
        return self.price + sign * ticks * Decimal(1).scaleb(-self.pdp)

    def quantity(self) -> Decimal:
        return Decimal(self.rng.randrange(1, 10 ** 6)).scaleb(-self.qdp)

    def text(self, levels) -> list[list[str]]:
        return [[f"{p:.{self.pdp}f}", f"{q:.{self.qdp}f}"] for p, q in levels]

    def change(self, E: int) -> dict:
        """Something happens in the book. -> the message about it. Some levels in it are new, some are gone, some never existed."""
        rng, prev = self.rng, self.u
        first = prev + 1 if self.spot else prev + rng.randrange(1, 4)
        self.u = first + rng.randrange(0, 6)
        sides, changes = [dict(self.log[-1].bids), dict(self.log[-1].asks)], []
        for side, sign in zip(sides, (-1, 1)):
            levels = [(self.at_distance(sign, i), Decimal(0) if rng.random() < 0.3 else self.quantity())
                      for i in rng.sample(range(1, 61), rng.randrange(0, 5))]
            apply(side, levels)
            changes.append(self.text(levels))
        message = {"e": "depthUpdate", "E": E, "s": self.sym, "U": first, "u": self.u, "b": changes[0], "a": changes[1]}
        if not self.spot:
            message |= {"T": E - 3, "pu": prev}
        self.log.append(Moment(E, self.u, *sides, message))
        return message

    def snapshot(self, back: int = 0, halfway: bool = False) -> dict:
        """The answer of REST as of `back` messages ago. halfway: that message is applied only in part, as REST does show it when
        asked in the middle of the 100 ms the message covers."""
        n = len(self.log) - 1 - back
        moment = self.log[n]
        lid, bids, asks = moment.u, moment.bids, moment.asks
        if halfway:
            m = moment.message
            assert m["U"] < m["u"], "a message with a single change has no middle"
            lid, bids, asks = m["U"], dict(self.log[n - 1].bids), self.log[n - 1].asks
            apply(bids, [(Decimal(p), Decimal(q)) for p, q in m["b"]])
        body = {"lastUpdateId": lid, "bids": self.text(sorted(bids.items(), reverse=True)), "asks": self.text(sorted(asks.items()))}
        return body if self.spot else body | {"E": moment.E, "T": moment.E}

    def book_at(self, ms: int) -> tuple[dict, dict]:
        moment = self.log[bisect_right(self.log, ms, key=lambda x: x.E) - 1]
        return moment.bids, moment.asks


def apply(side: dict, levels: list) -> None:
    for p, q in levels:
        if q:
            side[p] = q
        else:
            side.pop(p, None)


def exact(book) -> tuple[dict, dict]:
    """The levels of a reader.Book as decimals, to compare with Market.book_at()."""
    return tuple({Decimal(p).scaleb(-book.pdp): Decimal(q).scaleb(-book.qdp) for p, q in side.items()} for side in (book.bids, book.asks))


# ---------------------------------------------------------------------------------------------------- the network
class Socket:
    """A websocket as the recorder sees it. A test can make it late or break it; whatever is on its way then is lost."""

    def __init__(self, exchange: "Exchange", url: str):
        self.exchange, self.url = exchange, url
        self.streams, self.delay = set(), exchange.delay
        self.skew = len(exchange.sockets) % 7 - 3       # ms: every spot server stamps messages by its own clock
        self.inbox, self.at = asyncio.Queue(), 0.0
        self.open, self.close_code = True, 1006
        self.transport = SimpleNamespace(abort=self.abort)

    def deliver(self, message: dict | str) -> None:
        loop = asyncio.get_running_loop()
        self.at = max(self.at + 1e-6, loop.time() + self.delay)             # nothing overtakes on one connection
        text = message if isinstance(message, str) else json.dumps(message, ensure_ascii=False)
        loop.call_at(self.at, self.inbox.put_nowait, text)

    async def send(self, text: str) -> None:
        self.exchange.receive(self, text)

    def abort(self) -> None:
        if self.open:
            self.open = False
            self.inbox.put_nowait(None)

    async def close(self) -> None:
        await asyncio.sleep(0.2)                        # the closing handshake; messages keep coming meanwhile
        self.abort()

    async def __aiter__(self):
        while (text := await self.inbox.get()) is not None:
            yield text
        raise websockets.ConnectionClosedError(None, None)


class Exchange:
    """All four markets the recorder listens to, behind one network. submit() makes it an executor for REST requests: the answer is
    ready when it has travelled there and back."""

    def __init__(self):
        self.futures = {m.sym: m for m in (Market("BTCUSDT", "50000.0", 1, 3), Market("1000PEPEUSDT", "0.0100000", 7, 0),
                                           Market("币安人生USDT", "0.2500", 4, 1))}
        self.spot = {m.sym: m for m in (Market("BTCUSDT", "50010.00", 2, 8, True), Market("PEPEUSDT", "0.00001000", 8, 2, True))}
        self.delay, self.rtt, self.transfer = 0.12, 0.2, 0.05       # s: a message on its way, a request, the body of an answer
        self.offline = False
        self.refused = {}                               # a part of the path -> (HTTP status, headers)
        self.closed_to_new = False                      # new websocket connections are refused
        self.sockets: list[Socket] = []
        self.requests: list[str] = []
        self.marks: list[dict] = []
        self.liquidations = {"binance_futures": [], "bybit_futures": [], "okx_futures": []}
        self.delisted = {"OLDUSDT"}                     # futures the exchange still lists but does not trade
        self.bybit = ["BTCUSDT", "1000PEPEUSDT", "JDUSDT"]
        self.unknown_topics = set()                     # Bybit: contracts it lists but does not let subscribe to

    # ---------------------------------------------------------------- time
    @staticmethod
    def perf_ns() -> int:
        return round(asyncio.get_running_loop().time() * 1e9)

    def ns(self) -> int:
        return START_MS * 1_000_000 + self.perf_ns() - round(LOOP_START * 1e9)

    def ms(self) -> int:
        return self.ns() // 1_000_000

    # ---------------------------------------------------------------- websockets
    async def connect(self, url: str, **_) -> Socket:
        await asyncio.sleep(self.rtt)
        if self.offline:
            raise socket.gaierror(11001, "getaddrinfo failed")
        if self.closed_to_new:
            raise ConnectionRefusedError(10061, "refused")
        self.sockets.append(ws := Socket(self, url))
        return ws

    def receive(self, ws: Socket, text: str) -> None:
        if text == "ping":
            return ws.deliver("pong")
        msg = json.loads(text)
        if ws.url == WS_BYBIT:
            if msg["op"] == "ping":
                return ws.deliver({"success": True, "ret_msg": "pong", "op": "ping"})
            bad = next((t for t in msg["args"] if t in self.unknown_topics), None)
            if bad:                                     # one bad topic cancels the whole request
                return ws.deliver({"success": False, "ret_msg": f"error:handler not found,topic:{bad}", "req_id": msg["req_id"],
                                   "op": "subscribe"})
            ws.streams |= set(msg["args"])
            ws.deliver({"success": True, "ret_msg": "", "req_id": msg["req_id"], "op": "subscribe"})
        elif ws.url == WS_OKX:
            ws.streams |= {a["channel"] for a in msg["args"]}
            ws.deliver({"event": "subscribe", "arg": msg["args"][0]})
        else:
            ws.streams |= set(msg["params"])
            ws.deliver({"result": None, "id": msg["id"]})

    def carrying(self, stream: str, url: str = WS_DEPTH) -> list[Socket]:
        """Open connections with this stream, the oldest first."""
        return [ws for ws in self.sockets if ws.open and ws.url == url and stream in ws.streams]

    def books(self, sym: str, url: str = WS_DEPTH) -> list[Socket]:
        return self.carrying(f"{sym.lower()}@depth@100ms", url)

    def publish(self, url: str, stream: str, data: dict) -> None:
        for ws in self.carrying(stream, url):
            ws.deliver({"stream": stream, "data": data | {"E": data["E"] + ws.skew} if url == WS_SPOT else data})

    # ---------------------------------------------------------------- the life of the markets
    async def run(self) -> None:
        for step in itertools.count():
            await asyncio.sleep(0.1)
            for url, markets in ((WS_DEPTH, self.futures), (WS_SPOT, self.spot)):
                for m in markets.values():
                    if m.active and m.rng.random() < 0.4:
                        self.publish(url, f"{m.sym.lower()}@depth@100ms", m.change(self.ms()))
            if step % 10 == 5:
                for m in self.futures.values():
                    self.publish_mark(m)
            if step % 30 == 7:
                self.publish_liquidations(step // 30)

    def publish_mark(self, m: Market) -> None:
        E = self.ms()
        data = {"e": "markPriceUpdate", "E": E, "s": m.sym, "p": f"{m.quantity():.8f}", "i": f"{m.quantity():.8f}", "P": "1",
                "r": m.rng.choice(["0.00010000", "-0.00001234", ""]), "T": E // 28_800_000 * 28_800_000 + 28_800_000}
        self.marks.append(data)
        self.publish(WS_MARKET, f"{m.sym.lower()}@markPrice@1s", data)

    def publish_liquidations(self, n: int) -> None:
        """One liquidation at every exchange. Remembered as (contract, T, position, coins, the pair on Binance futures)."""
        E, T, long = self.ms(), self.ms() - 400, n % 2 == 0
        sym, side = ("BTCUSDT", "1000PEPEUSDT")[n % 3 == 1], "SELL" if long else "BUY"
        position, many = "long" if long else "short", 1000 if sym.startswith("1000") else 1
        self.liquidations["binance_futures"].append((sym, T, position, Decimal(n + 1) * many, sym))
        self.publish(WS_MARKET, "!forceOrder@arr", {"e": "forceOrder", "E": E, "o": {
            "s": sym, "S": side, "o": "LIMIT", "f": "IOC", "q": f"{n + 1}.0", "p": "49910.0", "ap": "49950.10", "X": "FILLED",
            "l": "0.5", "z": f"{n + 1}.000", "T": T}})
        for ws in self.carrying(f"allLiquidation.{sym}", WS_BYBIT):
            ws.deliver({"topic": f"allLiquidation.{sym}", "type": "snapshot", "ts": E,
                        "data": [{"T": T, "s": sym, "S": "Buy" if long else "Sell", "v": f"{n + 2}", "p": "0.04499"}]})
        self.liquidations["bybit_futures"].append((sym, T, position, Decimal(n + 2) * many, sym))
        inst, per = (("PEPE-USDT-SWAP", 10_000_000), ("BTC-USDT-SWAP", Decimal("0.01")))[sym == "BTCUSDT"]
        for ws in self.carrying("liquidation-orders", WS_OKX):
            detail = {"side": side.lower(), "posSide": position, "sz": f"{n + 3}", "bkPx": "0.0078", "bkLoss": "0", "ccy": "", "ts": str(T)}
            ws.deliver({"arg": {"channel": "liquidation-orders", "instType": "SWAP"}, "data": [
                {"instId": inst, "instType": "SWAP", "uly": inst[:-5], "instFamily": inst[:-5], "details": [detail]}]})
        self.liquidations["okx_futures"].append((inst, T, position, (n + 3) * per, sym))

    # ---------------------------------------------------------------- REST
    def submit(self, fn, *args) -> Future:
        """Run a request: it reaches the exchange after half of rtt, the headers are back after rtt and the body after transfer."""
        future, loop = Future(), asyncio.get_running_loop()
        future.set_running_or_notify_cancel()

        def arrive():
            try:
                result, wait = fn(*args), self.rtt / 2 + self.transfer
                loop.call_later(wait, future.set_result, result)
            except Exception as e:
                future.set_exception(e)
        loop.call_later(self.rtt / 2, arrive)
        return future

    def fetch(self, host: str, path: str, packed: bool = False) -> Response:
        """In place of net.fetch()."""
        path.encode("ascii")                            # http.client sends nothing else either
        self.requests.append(path)
        if self.offline:
            raise socket.gaierror(11001, "getaddrinfo failed")
        now, half = self.perf_ns(), round(self.rtt / 2 * 1e9)
        times = now - half, now + half, now + half + round(self.transfer * 1e9)
        for part, (status, headers) in self.refused.items():
            if part in path:
                return Response(status, headers, b'{"code":-1,"msg":"refused by the test"}', *times)
        url = urlsplit(path)
        body = self.answer(host, url.path, dict(parse_qsl(url.query)))
        return Response(200, {}, json.dumps(body).encode(), *times)

    def answer(self, host: str, path: str, query: dict) -> dict | list:
        futures, spot, bybit, okx = HOSTS.values()
        markets = self.futures if host == futures else self.spot
        sym = query.get("symbol")

        def symbols():
            names = [sym] if sym else [*markets, *(["OLDUSDT", "JDUSDT"] if host == futures else [])]
            filters = [{"filterType": "PRICE_FILTER", "tickSize": "0.10"},
                       {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"}]
            return {"symbols": [{
                "symbol": s, "status": "SETTLING" if host == futures and s in self.delisted else "TRADING", "contractType": "PERPETUAL",
                "onboardDate": 1_569_398_400_000, "baseAsset": s[:-4], "quoteAsset": "USDT", "marginAsset": "USDT", "filters": filters}
                for s in names]}

        def bybit_contracts():
            page = self.bybit[2:] if "cursor" in query else self.bybit[:2]
            return {"retCode": 0, "result": {"nextPageCursor": "" if "cursor" in query else "2", "list": [{
                "symbol": s, "status": "Trading", "contractType": "LinearPerpetual", "launchTime": "1584230400000",
                "baseCoin": s[:-4], "quoteCoin": "USDT", "settleCoin": "USDT",
                "priceFilter": {"tickSize": "0.1"}, "lotSizeFilter": {"qtyStep": "0.001", "minOrderQty": "0.001"}} for s in page]}}

        def okx_contracts():
            contracts = (("BTC", "USDT", "USDT", "0.01", "BTC", "linear"), ("PEPE", "USDT", "USDT", "10000000", "PEPE", "linear"),
                         ("BTC", "USD", "BTC", "100", "USD", "inverse"))
            return {"code": "0", "data": [{
                "instId": f"{coin}-{quote}-SWAP", "state": "live", "instType": "SWAP", "uly": f"{coin}-{quote}", "settleCcy": settle,
                "tickSz": "0.1", "lotSz": "0.01", "minSz": "0.01", "ctVal": value, "ctValCcy": ccy, "ctMult": "1", "ctType": kind,
                "listTime": "1573557408000"} for coin, quote, settle, value, ccy, kind in contracts]}

        prices = {**{s: str(m.price) for s, m in self.futures.items()}, "JDUSDT": "31.5"}      # another coin than JD at Bybit
        return {
            (futures, "/fapi/v1/time"): lambda: {"serverTime": self.ms()},
            (futures, "/fapi/v1/exchangeInfo"): symbols,
            (futures, "/fapi/v1/ticker/price"): lambda: [{"symbol": s, "price": p} for s, p in prices.items()],
            (futures, "/fapi/v1/ticker/24hr"): lambda: [{"symbol": s, "quoteVolume": str(i)} for i, s in enumerate(prices)],
            (futures, "/fapi/v1/depth"): lambda: markets[sym].snapshot(**markets[sym].view),
            (futures, "/fapi/v1/openInterest"): lambda: {"symbol": sym, "openInterest": f"{markets[sym].u}.250", "time": self.ms() - 900},
            (spot, "/api/v3/time"): lambda: {"serverTime": self.ms() + 40},
            (spot, "/api/v3/exchangeInfo"): symbols,
            (spot, "/api/v3/depth"): lambda: markets[sym].snapshot(**markets[sym].view),
            (bybit, "/v5/market/time"): lambda: {"retCode": 0, "result": {"timeNano": str(self.ns() - 25_000_000)}},
            (bybit, "/v5/market/instruments-info"): bybit_contracts,
            (bybit, "/v5/market/tickers"): lambda: {"retCode": 0, "result": {"list": [
                {"symbol": s, "markPrice": p} for s, p in (("BTCUSDT", "50020"), ("1000PEPEUSDT", "0.01001"), ("JDUSDT", "0.7"))]}},
            (okx, "/api/v5/public/time"): lambda: {"code": "0", "data": [{"ts": str(self.ms())}]},
            (okx, "/api/v5/public/instruments"): okx_contracts,
            (okx, "/api/v5/public/mark-price"): lambda: {"code": "0", "data": [
                {"instId": f"{s}-SWAP", "markPx": p} for s, p in (("BTC-USDT", "49990"), ("PEPE-USDT", "0.00001"), ("BTC-USD", "50000"))]},
        }[host, path]()

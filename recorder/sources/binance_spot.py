"""Binance spot: the books of those chosen pairs that exist on spot."""
from __future__ import annotations

import asyncio
import json
from typing import TYPE_CHECKING
from urllib.parse import quote

from ..codes import SourceCode
from ..config import (
    SPOT,
    SPOT_DEEP,
    SPOT_IP_WEIGHT_PAUSE,
    SPOT_WAIT_S,
    SPOT_WEIGHT,
    SPOT_WEIGHT_MIN,
    WS_SPOT,
)
from ..derived import coin_of
from ..net import RestError
from .books import Books, binance_row

if TYPE_CHECKING:
    from ..engine import Recorder


class Spot(Books):
    """An additional source; its pairs follow from those of the futures: 1000PEPEUSDT there is PEPEUSDT here."""
    key = SPOT
    same_ms = 1000                                              # every spot server stamps its own E, they differ by a few ms
    weight_min, ip_pause = SPOT_WEIGHT_MIN, SPOT_IP_WEIGHT_PAUSE
    time_api = "/api/v3/time", lambda d: d["serverTime"] * 1_000_000
    INFO = "/api/v3/exchangeInfo?showPermissionSets=false"

    def __init__(self, rec: Recorder):
        super().__init__(rec)
        self.waits = True
        self.of: dict[str, str] = {}                            # spot pair -> futures pair

    async def instruments(self) -> list[tuple]:
        await self.spend(20)
        rows = self.parsed(json.loads((await self.rest(self.INFO, packed=True)).body)["symbols"], binance_row)
        traded = {r[0] for r in rows if r[1] == "TRADING"}
        if not self.of:                                         # the pairs are chosen once, at the start
            main = self.rec.main
            for fut in main.pairs:
                base, quote_ = main.listed.get(fut, ("", ""))
                coin, many = coin_of(base)
                for sym in dict.fromkeys((base + quote_, coin + quote_ if many else "")):   # the exact name goes first: 1000SATSUSDT
                    if sym in traded:                                                       # exists on both markets
                        self.of.setdefault(sym, fut)
                        break
        return [r for r in rows if r[4] == "USDT"]

    async def match(self, units: dict[str, tuple], day: str) -> None:
        self.pairs_of = dict(self.of)                           # within one exchange the name of a coin is one and the same

    async def trading(self, syms: list[str]) -> set[str]:
        ok = set(syms)                                          # the full list is 7 MB, so we ask about each silent pair
        for sym in syms[:10]:
            await self.spend(20)
            try:
                info = json.loads((await self.rest(f"{self.INFO}&symbol={quote(sym)}")).body)
            except RestError as e:
                if e.status != 400:
                    raise
                ok.discard(sym)                                 # "Invalid symbol": the exchange has removed it altogether
                continue
            if info["symbols"][0]["status"] != "TRADING":
                ok.discard(sym)
        return ok

    async def begin(self) -> None:
        await self.rec.ready.wait()
        until, main = self.now() + SPOT_WAIT_S, self.rec.main   # futures matter most at the start: spot does not share the line with them
        while self.now() < until and any(p.next_snap is None and not p.dead for p in main.pairs.values()):
            await asyncio.sleep(1)
        self.waits, self.ok_at = False, self.now()
        self.t0 = self.ok_at
        await self.first_ref()
        absent = [s for s in main.pairs if s not in self.of.values()]
        self.event("SPOT_PAIRS", ",".join(s if s == f else f"{f}={s}" for s, f in self.of.items()) + "; not on spot: " + ",".join(absent))
        self.open_books(list(self.of), "spot", WS_SPOT)
        for job in [line.run for line in self.lines] + [self.snap_loop, self.lag_loop, self.watch_loop, self.ref_loop, self.offset_loop]:
            self.start(job)

    def snap_request(self, sym: str) -> tuple[str, int]:
        limit = 5000 if sym in SPOT_DEEP else 1000
        return f"/api/v3/depth?symbol={quote(sym)}&limit={limit}", SPOT_WEIGHT[limit]

    def health(self, now: float) -> tuple[bool | None, dict | None]:
        alive, live, _ = self.live(now)
        if self.waits:
            return None, dict(code=SourceCode.WAITING_FOR_FUTURES)
        if self.ref and not self.pairs:
            return None, dict(code=SourceCode.NO_SUCH_PAIRS)
        ok = bool(live) and len(live) == len(alive)
        return ok, dict(code=SourceCode.PAIRS_LIVE, live=len(live), total=len(self.pairs)) if live else None

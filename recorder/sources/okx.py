"""OKX: liquidations of all perpetual contracts."""
import json

from ..codes import Trouble
from ..config import OKX, PONG_SILENCE_S, WS_OKX
from ..connection import Conn, Line
from ..derived import coin_of, times
from ..net import RestError
from ..tables import LIQ_COLUMNS
from .base import Liquidations


class Okx(Liquidations):
    """One subscription covers all contracts. The exchange itself warns that it sends neither all liquidations nor in order."""
    key, ping = OKX, "ping"
    ref_first = False                                           # without the instrument list rows are written, only derived_* are empty
    time_api = "/api/v5/public/time", lambda d: int(d["data"][0]["ts"]) * 1_000_000

    async def api(self, path: str) -> list[dict]:
        d = json.loads((await self.rest(path, packed=True)).body)
        if d.get("code") != "0":
            raise RestError(f"request refused ({d.get('code')}): {d.get('msg')}")
        return d["data"]

    async def instruments(self) -> list[tuple]:
        def row(s):
            base, _, quote = s["uly"].partition("-")
            return (s["instId"], s["state"], s["instType"], base, quote, s["settleCcy"], s["tickSz"], s["lotSz"], s["minSz"],
                    s["ctVal"], s["ctValCcy"], s["ctMult"], s["ctType"], s["listTime"])
        return self.parsed(await self.api("/api/v5/public/instruments?instType=SWAP"), row)

    def unit(self, r: dict) -> tuple[str, str | None]:
        """OKX counts in contracts: coins per contract = ctVal * ctMult. For inverse ones (to USD) it depends on the price: None."""
        coin, many = coin_of(r["base"])
        fixed = many and r["contract_kind"] == "linear" and r["contract_value_ccy"] == r["base"]
        return coin, times(r["contract_value"], r["contract_multiplier"], many) if fixed else None

    async def prices(self) -> dict[str, float]:
        return {r["instId"]: float(r["markPx"]) for r in await self.api("/api/v5/public/mark-price?instType=SWAP") if r["markPx"]}

    def assign(self) -> None:
        self.lines.append(Line(self, "okx", WS_OKX, ["liquidation-orders"], self.on_liq, silence=PONG_SILENCE_S))

    async def subscribe(self, conn: Conn) -> None:
        await conn.ws.send(json.dumps({"op": "subscribe", "args": [{"channel": "liquidation-orders", "instType": "SWAP"}]}))

    def reply(self, conn: Conn, msg: dict) -> None:
        if msg["event"] == "subscribe":
            conn.acked = True
        elif msg["event"] == "error":
            self.event("SUBSCRIBE_ERROR", f"{conn.line.name}: {msg}")
            conn.drop(Trouble.SUBSCRIPTION_REJECTED, "subscription rejected by the exchange")
        else:
            self.event("NOTICE", f"{conn.line.name}: {msg}")
            if msg.get("code") == "64008":                      # the exchange closes the connection in a minute: replace it now
                conn.line.replace("announced service upgrade")

    def on_liq(self, conn: Conn, raw: str) -> None:
        recv_ms = self.clock.ms()
        if raw == "pong":
            return
        msg = json.loads(raw, parse_float=str)
        if "data" not in msg:
            return self.reply(conn, msg)
        rows = []
        for i in msg["data"]:
            for x in i["details"]:
                x = {**i, **x}
                if missing := {"instId", "sz", "ts"} - x.keys():    # pointless without them: let the whole message go to events
                    raise KeyError(*sorted(missing))
                rows.append(([x.get(k, "") for _, k in LIQ_COLUMNS[OKX]], int(x["ts"])))
        self.came(conn, "*")
        self.heard = self.now()
        for fields, T in rows:
            # side is that of the order, posSide that of the position. The documentation is unambiguous only if posSide is long or short
            position = {("sell", "long"): "long", ("buy", "short"): "short"}.get((fields[1], fields[2]), "")
            self.liquidation(conn, fields, (T,), recv_ms, position, fields[3])

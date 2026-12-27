"""What is particular to each exchange: its vocabulary, its limits and its bad manners."""
import asyncio
import csv
import json
from types import SimpleNamespace

import pytest
from exchange import START_MS
from harness import idle_recorder

import reader
from recorder import config
from recorder.config import BYBIT, FUTURES, OKX, SPOT, WS_BYBIT, WS_OKX
from recorder.connection import Conn, Line
from recorder.derived import Contract
from recorder.tables import LIQ_HEADERS

SYM = "BTCUSDT"


def events(data, kind):
    df = reader.load_events(START_MS - 10 ** 8, START_MS + 10 ** 8, data)
    return df[df["kind"] == kind]


@pytest.fixture
def desk(exchange, data):
    return lambda: idle_recorder(exchange, data)


def connection(source) -> Conn:
    return Conn(Line(source, "test", "wss://test", [], source.on_liq), SimpleNamespace(), None, source.now())


def rows(rec) -> list[dict]:
    """The liquidations received so far, as they will be written."""
    return [next(csv.DictReader([LIQ_HEADERS[src], line])) for src, _, line in rec.liq_buf]


# ---------------------------------------------------------------------------------------------------- liquidations
def binance(sym=SYM, side="SELL", z="0.0140", **extra):
    return json.dumps({"stream": "!forceOrder@arr", "data": {"e": "forceOrder", "E": START_MS, "o": {
        "s": sym, "S": side, "o": "LIMIT", "f": "IOC", "q": "0.014", "p": "9910", "ap": "9910.0", "X": "FILLED", "l": "0.014", "z": z,
        "T": START_MS - 5, **extra}}})


def bybit(sym=SYM, side="Buy", v="20000", ts=START_MS):
    return json.dumps({"topic": f"allLiquidation.{sym}", "ts": ts, "data": [{"T": ts - 5, "s": sym, "S": side, "v": v, "p": "0.04499"}]})


def okx(inst="BTC-USDT-SWAP", ts=START_MS, **detail):
    detail = {"bkLoss": "0", "bkPx": "0.007831", "ccy": "", "posSide": "long", "side": "sell", "sz": "13", "ts": str(ts)} | detail
    return json.dumps({"arg": {}, "data": [{"instId": inst, "instType": "SWAP", "uly": inst[:-5], "details": [detail]}]})


@pytest.mark.parametrize("key, message, position", [
    (FUTURES, binance(side="SELL"), "long"), (FUTURES, binance(side="BUY"), "short"),                   # side of the order
    (BYBIT, bybit(side="Buy"), "long"), (BYBIT, bybit(side="Sell"), "short"),                           # side of the position
    (OKX, okx(side="sell", posSide="long"), "long"), (OKX, okx(side="buy", posSide="short"), "short"),
    (OKX, okx(side="buy", posSide="long"), ""), (OKX, okx(side="sell", posSide="net"), "")])            # not said clearly enough
async def test_which_position_was_liquidated(desk, key, message, position):
    source = desk().sources[key]
    source.on_liq(connection(source), message)
    assert [r["derived_position"] for r in rows(source.rec)] == [position]


async def test_quantity_in_coins_is_exact_or_empty(desk):
    rec = desk()
    rec.main.ref = {SYM: Contract("BTC", "1", SYM), "1000PEPEUSDT": Contract("PEPE", "1000", "1000PEPEUSDT")}
    rec.sources[OKX].ref = {"BTC-USDT-SWAP": Contract("BTC", "0.01", SYM), "BTC-USD-SWAP": Contract("BTC", None, "")}
    for source, message in ((rec.main, binance()), (rec.main, binance("1000PEPEUSDT", z="0.3")), (rec.main, binance("BTCUSD_PERP", ps="BTCUSD")),
                            (rec.sources[OKX], okx()), (rec.sources[OKX], okx("BTC-USD-SWAP")), (rec.sources[OKX], okx("NEW-USDT-SWAP"))):
        source.on_liq(connection(source), message)
    assert [(r["derived_coin"], r["derived_qty"], r["derived_pair"]) for r in rows(rec)] == [
        ("BTC", "0.014", SYM), ("PEPE", "300", "1000PEPEUSDT"), ("", "", ""),           # COIN-M is counted in contracts
        ("BTC", "0.13", SYM), ("BTC", "", ""), ("", "", "")]
    assert [r["filled_qty"] for r in rows(rec)[:2]] == ["0.0140", "0.3"], "the exchange's own text stays as it is"


@pytest.mark.parametrize("key, message", [(FUTURES, binance()), (BYBIT, bybit()), (OKX, okx())])
async def test_repeat_is_dropped_only_if_it_comes_over_another_connection(desk, key, message):
    source = desk().sources[key]
    old, new = connection(source), connection(source)
    source.on_liq(old, message)
    source.on_liq(new, message)
    assert len(source.rec.liq_buf) == 1
    source.on_liq(old, message)                         # equal rows of one connection are two liquidations
    assert len(source.rec.liq_buf) == 2


async def test_late_liquidation_is_filed_under_the_day_of_its_arrival(desk):
    source = desk().sources[OKX]
    await asyncio.sleep(130)                            # past midnight
    source.on_liq(connection(source), okx(ts=START_MS - 40_000_000))
    (_, day, _), = source.rec.liq_buf
    row, = rows(source.rec)
    assert day == "2026-01-01"
    assert row["time_utc"] == "2025-12-31 12:51:20.000"
    assert int(row["recv_ms"]) - int(row["T"]) == 40_130_000


async def test_value_with_a_line_break_goes_to_the_journal_and_its_neighbours_to_the_file(desk):
    source = desk().sources[BYBIT]
    message = json.loads(bybit())
    message["data"] = [message["data"][0] | {"v": v} for v in ("1", "2\n3", "4")]
    source.on_liq(connection(source), json.dumps(message))
    assert [r["qty"] for r in rows(source.rec)] == ["1", "4"]
    assert [e[3] for e in source.rec.buf["events"]] == ["MESSAGE_ERROR"]


async def test_okx_row_without_a_mandatory_field_is_not_written_half_empty(desk):
    source = desk().sources[OKX]
    message = json.loads(okx())
    del message["data"][0]["details"][0]["sz"]
    with pytest.raises(KeyError, match="sz"):           # Conn.read() puts the whole message into the journal
        source.on_liq(connection(source), json.dumps(message))
    assert not source.rec.liq_buf


# ---------------------------------------------------------------------------------------------------- subscriptions
async def test_bybit_topic_that_is_refused_does_not_cost_the_others(recording, exchange, data):
    exchange.unknown_topics = {"allLiquidation.JDUSDT"}
    async with recording() as rec:
        await asyncio.sleep(40)
        assert rec.sources[BYBIT].state(rec.now())["ok"]
        assert len([ws for ws in exchange.sockets if ws.url == WS_BYBIT]) == 1, "the subscription is repaired without reconnecting"
    assert "JDUSDT" in events(data, "SUBSCRIBE_ERROR")["detail"].iloc[0]
    assert len(reader.load_liquidations(BYBIT, START_MS, exchange.ms(), data=data)) > 5


async def test_bybit_topic_that_is_refused_is_left_alone_for_a_while(recording, exchange, data, monkeypatch):
    monkeypatch.setitem(config.REF_EVERY_S, BYBIT, 30)              # with every list the topic could be asked for again
    monkeypatch.setattr("recorder.sources.bybit.BAN_S", 150)        # an hour is too long for a scenario
    exchange.unknown_topics = {"allLiquidation.JDUSDT"}
    async with recording():
        await asyncio.sleep(140)
        exchange.unknown_topics = set()
        assert not exchange.carrying("allLiquidation.JDUSDT", WS_BYBIT)
        await asyncio.sleep(60)
        assert len(exchange.carrying("allLiquidation.JDUSDT", WS_BYBIT)) == 1
    assert len(events(data, "SUBSCRIBE_ERROR")) == 1
    assert events(data, "CONTRACTS")["detail"].tolist() == ["+JDUSDT"]


async def test_bybit_contract_listed_later_is_subscribed_to_on_the_open_connection(recording, exchange, data, monkeypatch):
    monkeypatch.setitem(config.REF_EVERY_S, BYBIT, 60)
    async with recording():
        await asyncio.sleep(30)
        exchange.bybit += ["NEWUSDT"]
        exchange.bybit.remove("JDUSDT")
        await asyncio.sleep(60)
        ws, = exchange.carrying("allLiquidation.NEWUSDT", WS_BYBIT)
        assert ws is next(ws for ws in exchange.sockets if ws.url == WS_BYBIT)
    assert events(data, "CONTRACTS")["detail"].tolist() == ["+NEWUSDT -JDUSDT"]


@pytest.mark.parametrize("key, path", [(BYBIT, "/v5/market/instruments-info"), (OKX, "/api/v5/public/instruments")])
async def test_contracts_of_other_exchanges_are_requested_every_ten_minutes(desk, exchange, key, path):
    def asked():
        return len([p for p in exchange.requests if p.startswith(path)])
    job = asyncio.create_task(desk().sources[key].ref_loop())
    await asyncio.sleep(135)                            # past midnight: a new day needs a new list anyway
    before = asked()
    await asyncio.sleep(580)
    assert asked() == before
    await asyncio.sleep(30)
    assert asked() > before
    job.cancel()


async def test_okx_announcement_of_a_restart_replaces_the_connection(recording, exchange, data):
    async with recording():
        await asyncio.sleep(20)
        old, = exchange.carrying("liquidation-orders", WS_OKX)
        old.deliver({"event": "notice", "code": "64008", "msg": "The connection will soon be closed for a service upgrade."})
        await asyncio.sleep(70)
        new, = exchange.carrying("liquidation-orders", WS_OKX)
        assert new is not old
    assert events(data, "CONN_DISCONNECTED").empty
    rows_ = reader.load_liquidations(OKX, START_MS, exchange.ms(), data=data)["T"].tolist()
    sent = [T for _, T, *_ in exchange.liquidations[OKX]]
    assert rows_ == sent[sent.index(rows_[0]):][:len(rows_)]


async def test_message_that_makes_no_sense_is_journaled_and_changes_nothing(recording, exchange, data):
    async with recording():
        await asyncio.sleep(20)
        ws = exchange.books(SYM)[0]
        ws.deliver("<html>502 Bad Gateway</html>")
        ws.deliver({"stream": "x", "data": {"e": "depthUpdate", "s": "NOSUCHUSDT", "E": 1}})
        await asyncio.sleep(20)
        assert ws.open
    details = events(data, "MESSAGE_ERROR")["detail"].tolist()
    assert len(details) == 2
    assert "502 Bad Gateway" in details[0]
    assert events(data, "GAP").empty


# ---------------------------------------------------------------------------------------------------- REST
async def test_names_that_are_not_ascii_are_quoted_in_requests(desk):
    """http.client refuses such a path; without quoting these pairs would be left without snapshots and open interest."""
    rec = desk()
    paths = [rec.sources[key].snap_request("币安人生USDT")[0] for key in (FUTURES, SPOT)]
    assert all("symbol=%E5%B8%81%E5%AE%89%E4%BA%BA%E7%94%9FUSDT&" in path for path in paths)
    rec.main.open_books(["币安人生USDT"], "depth", "wss://test")
    await rec.main.oi_one(rec.main.pairs["币安人生USDT"])
    assert rec.main.oi_count == 1


async def test_snapshot_and_open_interest_are_timed_when_the_whole_answer_is_in(desk, exchange):
    """The body may come long after the headers. Until then nobody knew the value."""
    exchange.transfer = 3.0
    futures = desk().main
    futures.open_books([SYM], "depth", "wss://test")
    pair = futures.pairs[SYM]
    await futures.oi_one(pair)
    assert futures.rec.buf[f"{FUTURES}/oi"][0][2] == exchange.ms() == START_MS + 3200
    await futures.snapshot(pair, "start", futures.snap_request(SYM)[0])
    assert futures.rec.buf[f"{FUTURES}/snap"][0][1] == exchange.ms() == START_MS + 6400


@pytest.mark.parametrize("status, headers, pause", [(429, {"Retry-After": "40"}, 40), (418, {"Retry-After": "40"}, 40), (403, {}, 60)])
async def test_no_requests_while_the_exchange_forbids_them(recording, exchange, data, status, headers, pause):
    async with recording() as rec:
        await asyncio.sleep(20)
        exchange.refused = {"/fapi/": (status, headers)}
        while rec.main.rest_free():
            await asyncio.sleep(0.05)
        exchange.refused = {}
        asked = len([path for path in exchange.requests if "/fapi/" in path])
        await asyncio.sleep(pause - 3)
        assert len([path for path in exchange.requests if "/fapi/" in path]) == asked
        assert {"code": "REQUESTS_PAUSED"} in rec.status()["problems"]
        assert rec.sources[SPOT].rest_free(), "every exchange has limits of its own"
        await asyncio.sleep(45)
        assert len([path for path in exchange.requests if "/fapi/" in path]) > asked
        assert rec.status()["problems"] == []
    assert len(events(data, "REST_LIMIT")) == 1


async def test_silence_is_noticed_while_requests_are_forbidden(recording, exchange, data):
    """The check of a silent pair waits until the exchange allows requests again; the watchdog must not wait with it."""
    async with recording() as rec:
        await asyncio.sleep(20)
        exchange.futures["1000PEPEUSDT"].active = False
        exchange.refused = {"/fapi/": (429, {"Retry-After": "300"})}
        await asyncio.sleep(130)
        assert rec.main.checking
        exchange.books(SYM)[0].delay = 10_000
        await asyncio.sleep(60)
        assert rec.main.checking
    assert "depth1: silence" in events(data, "CONN_DISCONNECTED")["detail"].tolist()


async def test_failed_snapshot_is_reported_once_and_requested_again(recording, exchange, data):
    exchange.refused = {"/fapi/v1/depth": (500, {})}
    async with recording() as rec:
        await asyncio.sleep(40)
        assert rec.status()["problems"] == [{"code": "NO_SNAPSHOTS", "pairs": 3}]
        exchange.refused = {}
        await asyncio.sleep(20)
        assert rec.status()["problems"] == []
        assert rec.status()["pairs_synced"] == 3
    assert sorted(events(data, "SNAP_FAIL")["sym"]) == sorted(exchange.futures)


async def test_missing_open_interest_is_journaled_whenever_the_list_of_pairs_changes(desk, exchange):
    futures = desk().main
    futures.open_books([SYM, "1000PEPEUSDT"], "depth", "wss://test")
    exchange.refused = {"openInterest": (400, {})}
    await futures.oi_one(futures.pairs[SYM])
    for bad in ([SYM], [SYM], [SYM, "1000PEPEUSDT"], ["1000PEPEUSDT"], [], []):
        futures.report_oi(bad)
    journal = [(kind, detail) for _, _, _, kind, detail, *_ in futures.rec.buf["events"]]
    assert [kind for kind, _ in journal] == ["OI_FAIL", "OI_FAIL", "OI_FAIL", "OI_OK"]
    assert "HTTP 400" in journal[0][1], "the cause has to be there, too"


# ---------------------------------------------------------------------------------------------------- the pairs
async def test_delisted_pair_is_let_go(recording, exchange, data):
    async with recording() as rec:
        await asyncio.sleep(20)
        exchange.futures["1000PEPEUSDT"].active = False
        exchange.delisted.add("1000PEPEUSDT")
        await asyncio.sleep(150)
        status = rec.status()
        assert (status["pairs_total"], status["pairs_alive"], status["pairs_live"]) == (3, 2, 2)
        assert status["sources"][0]["ok"]
    assert events(data, "DELISTED")["sym"].tolist() == ["1000PEPEUSDT"]
    assert events(data, "PAIR_SILENT").empty


async def test_spot_pair_the_exchange_does_not_know_any_more_is_let_go(recording, exchange, data):
    async with recording() as rec:
        await asyncio.sleep(20)
        exchange.spot["PEPEUSDT"].active = False
        exchange.refused = {"symbol=PEPEUSDT": (400, {})}           # "Invalid symbol"
        await asyncio.sleep(150)
        assert rec.status()["sources"][1] == {"id": SPOT, "ok": True, "code": "PAIRS_LIVE", "live": 1, "total": 2}
    assert events(data, "DELISTED")["sym"].tolist() == ["PEPEUSDT"]
    assert events(data, "PAIR_SILENT").empty


async def test_silent_pair_that_is_still_trading_gets_a_new_connection(recording, exchange, data):
    async with recording():
        await asyncio.sleep(20)
        ws, = exchange.books("1000PEPEUSDT")
        ws.streams.remove("1000pepeusdt@depth@100ms")   # the exchange has forgotten this one
        await asyncio.sleep(170)
        assert not ws.open
        assert len(exchange.books("1000PEPEUSDT")) == 1
    assert "1000PEPEUSDT" in events(data, "PAIR_SILENT")["detail"].iloc[0]
    assert events(data, "GAP")["sym"].tolist() == ["1000PEPEUSDT"], "the other pairs of this connection have lost nothing"


async def test_pairs_are_taken_from_the_file_in_its_order(desk, tmp_path):
    futures = desk().main
    (tmp_path / "pairs.txt").write_text("# mine\njdusdt, OLDUSDT # both\nJDUSDT\n1000PEPEUSDT BTCUSDT\n", encoding="utf-8-sig")
    assert await futures.choose_pairs(2) == ["JDUSDT", "1000PEPEUSDT"]
    assert futures.rec.notes == [{"code": "PAIRS_NOT_TRADING", "pairs": ["OLDUSDT"], "more": 0}]
    assert await futures.choose_pairs(3) == ["JDUSDT", "1000PEPEUSDT", SYM]


async def test_too_short_a_list_is_topped_up_with_the_most_traded_pairs(desk, tmp_path):
    futures = desk().main
    (tmp_path / "pairs.txt").write_text("BTCUSDT\n", encoding="utf-8")
    assert await futures.choose_pairs(3) == [SYM, "JDUSDT", "1000PEPEUSDT"]
    assert futures.rec.notes == [{"code": "PAIRS_ADDED", "matched": 1, "added": 2}]


async def test_missing_list_is_created(desk, tmp_path):
    futures = desk().main
    (tmp_path / "pairs.txt").unlink()
    assert await futures.choose_pairs(2) == [SYM, "1000PEPEUSDT"]
    text = (tmp_path / "pairs.txt").read_text(encoding="utf-8-sig")
    assert text.startswith("# ")
    assert text.split("\n\n")[0].splitlines()[3] == SYM

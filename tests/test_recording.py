"""One recording from the choice of pairs to the last file, compared piece by piece with what the exchanges have sent.

It begins two minutes before New Year (UTC) on a PC whose clock is 7.3 s slow; after three minutes the connection with the futures
books breaks off.
"""
import asyncio
import json
import re
from collections import Counter
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest
from exchange import START_MS, Exchange, exact
from harness import ROOT, plug_in, recording_of, run_virtual

import reader
from recorder import codes
from recorder.config import BYBIT, FUTURES, OKX, SPOT

ALL_BOOKS = [(FUTURES, "BTCUSDT"), (FUTURES, "1000PEPEUSDT"), (FUTURES, "币安人生USDT"), (SPOT, "BTCUSDT"), (SPOT, "PEPEUSDT")]


@pytest.fixture(scope="module")
def recorded(tmp_path_factory):
    folder = tmp_path_factory.mktemp("recording")
    data, exchange, statuses = folder / "data", Exchange(), []
    (data / "_state").mkdir(parents=True)

    async def scenario():
        async with recording_of(exchange, data) as rec:
            write = rec.write_status

            def keep(text):
                statuses.append(json.loads(text))
                return write(text)
            rec.write_status = keep
            await asyncio.sleep(180)
            exchange.books("BTCUSDT")[0].abort()
            broke = exchange.ms()
            await asyncio.sleep(60)
        return broke, exchange.ms()

    with pytest.MonkeyPatch.context() as mp:
        plug_in(mp, exchange, folder)
        broke, end = run_virtual(scenario())
    return SimpleNamespace(data=data, exchange=exchange, statuses=statuses, broke=broke, span=(START_MS, end + 60_000), end=end)


def market(recorded, source, sym):
    return (recorded.exchange.futures if source == FUTURES else recorded.exchange.spot)[sym]


def part_of(whole: list, piece: list) -> bool:
    """The piece is an unbroken stretch of the whole."""
    return bool(piece) and piece[0] in whole and whole[whole.index(piece[0]):][:len(piece)] == piece


# ---------------------------------------------------------------------------------------------------- books
@pytest.mark.parametrize("source, sym", ALL_BOOKS)
def test_every_book_is_right_and_unknown_only_around_the_break(recorded, source, sym):
    m, unknown, known = market(recorded, source, sym), [], 0
    for t, book in reader.replay(source, sym, range(START_MS + 10_050, recorded.end - 2000, 200), recorded.data):
        if book:
            known += 1
            assert exact(book) == m.book_at(t)
        else:
            unknown.append(t)
    assert known > 1000
    if source == SPOT:
        assert not unknown
    else:
        assert recorded.broke - 1000 < unknown[0] <= unknown[-1] < recorded.broke + 6000


@pytest.mark.parametrize("source, sym", ALL_BOOKS)
def test_every_message_is_stored_exactly(recorded, source, sym):
    sent = {m.u: m.message for m in market(recorded, source, sym).log[1:]}
    rows = reader.load_depth(source, sym, *recorded.span, recorded.data).to_pylist()
    assert len(rows) > 500
    for row in rows:
        message = sent[row["u"]]
        for column in {"U", "T", "pu"} & row.keys():
            assert row[column] == message[column]
        assert abs(row["E"] - message["E"]) <= 3        # spot servers do not agree on it
        for side, prices, quantities in (("b", "bp", "bq"), ("a", "ap", "aq")):
            assert [(Decimal(p).scaleb(-row["pdp"]), Decimal(q).scaleb(-row["qdp"])) for p, q in zip(row[prices], row[quantities])] == [
                (Decimal(p), Decimal(q)) for p, q in message[side]]


def test_arrival_times_follow_the_exchange_and_not_the_clock_of_the_pc(recorded):
    depth = reader.load_depth(FUTURES, "BTCUSDT", *recorded.span, recorded.data).to_pandas()
    mark = reader.load_mark("BTCUSDT", *recorded.span, data=recorded.data)
    for table in (depth, mark):
        assert (table["recv_ms"] - table["E"]).between(119, 121).all(), "every message takes 120 ms here"


# ---------------------------------------------------------------------------------------------------- everything else
@pytest.mark.parametrize("sym", ["BTCUSDT", "币安人生USDT"])
def test_mark_prices(recorded, sym):
    sent = [(m["E"], Decimal(m["p"]), Decimal(m["i"]), m["r"] and Decimal(m["r"]), m["T"]) for m in recorded.exchange.marks if m["s"] == sym]
    got = [(r["E"], Decimal(r["mark"]).scaleb(-r["pdp"]), Decimal(r["index"]).scaleb(-r["pdp"]),
            "" if r["funding"] is None else Decimal(r["funding"]).scaleb(-r["fdp"]), r["next_funding_ms"])
           for r in reader._load(FUTURES, "mark", sym, *recorded.span, recorded.data, "recv_ms").to_pylist()]
    assert len(got) > 200
    assert part_of(sent, got)


def test_open_interest(recorded):
    df = reader.load_oi("币安人生USDT", *recorded.span, data=recorded.data)
    assert len(df) >= 6
    assert df["T"].diff().dropna().between(29_900, 30_100).all()
    # the value was read 900 ms after T; the headers took 100 ms to come back and the body 50 ms more: only then was it known
    assert (df["recv_ms"] - df["T"] == 1050).all()
    known = {Decimal(m.u) + Decimal("0.25") for m in market(recorded, FUTURES, "币安人生USDT").log}
    assert {Decimal(int(oi)).scaleb(-int(dp)) for oi, dp in zip(df["oi"], df["qdp"])} <= known


@pytest.mark.parametrize("source", reader.LIQUIDATIONS)
def test_liquidations_are_complete_and_comparable(recorded, source):
    df = reader.load_liquidations(source, *recorded.span, data=recorded.data)
    got = [(r["symbol"], r["T"], r["derived_position"], Decimal(r["derived_qty"]), r["derived_pair"]) for r in df.to_dict("records")]
    assert len(got) > 60
    assert part_of(recorded.exchange.liquidations[source], got)
    assert [p.name for p in sorted((recorded.data / source / "liquidations").iterdir())] == ["2025-12-31.csv", "2026-01-01.csv"]


def test_contracts_of_other_exchanges_are_matched_by_name_and_price(recorded):
    def pairs(source):
        df = reader.load_instruments(source, recorded.end, recorded.data)
        return dict(zip(df["symbol"], df["derived_pair"]))
    assert pairs(BYBIT) == {"BTCUSDT": "BTCUSDT", "1000PEPEUSDT": "1000PEPEUSDT", "JDUSDT": ""}, "JD there is another coin than here"
    assert pairs(OKX) == {"BTC-USDT-SWAP": "BTCUSDT", "PEPE-USDT-SWAP": "1000PEPEUSDT", "BTC-USD-SWAP": ""}
    assert pairs(SPOT) == {"BTCUSDT": "BTCUSDT", "PEPEUSDT": "1000PEPEUSDT"}


def test_journal_tells_the_story(recorded):
    events = reader.load_events(*recorded.span, recorded.data)
    main = events[events["source"] == FUTURES]
    assert main["kind"].iloc[-1] == "STOP"
    assert main.loc[main["kind"] == "START", "detail"].tolist() == ["BTCUSDT,1000PEPEUSDT,币安人生USDT"]
    kinds = Counter(events["kind"])
    assert kinds["CONN_DISCONNECTED"] == kinds["RECONNECT"] == 1
    assert kinds["GAP"] == 3, "every pair of the broken connection"
    assert not {"ERROR", "WRITE_ERROR", "MESSAGE_ERROR", "DROPPED", "SUPPRESSED"} & kinds.keys()
    offsets = {r["source"]: r["detail"].split()[0] for r in events[events["kind"] == "CLOCK_OFFSET"].to_dict("records")}
    assert offsets == {SPOT: "offset_ms=+40.0", BYBIT: "offset_ms=-25.0", OKX: "offset_ms=+0.0"}


def test_files_lie_where_the_format_says(recorded):
    files = [p.relative_to(recorded.data).as_posix() for p in recorded.data.rglob("*") if p.is_file()]
    segments = [f for f in files if f.endswith(".parquet")]
    assert not [f for f in files if ".part" in f]
    assert {f.rsplit("/", 3)[0] for f in segments} == set(reader.SCHEMAS)
    for f in segments:
        kind, day, hour, name = f.rsplit("/", 3)
        stamp = re.fullmatch(r"seg_(\d{4})(\d\d)(\d\d)T(\d\d)\d{10}\.parquet", name)
        assert stamp, name
        assert (day, hour) == ("-".join(stamp.groups()[:3]), stamp[4])
        exchange, name_, what, version = reader.origin(recorded.data / f)
        assert kind == ("events" if what == "events" else f"{exchange}_{name_}/{what}")
        assert version == "2"
    assert {f.split("/")[2] for f in segments if f.startswith(FUTURES)} == {"2025-12-31", "2026-01-01"}
    assert (recorded.data / "FORMAT.md").read_bytes() == (ROOT / "FORMAT.md").read_bytes()


def test_segment_is_named_after_the_start_of_its_minute(recorded):
    for path in recorded.data.rglob("*.parquet"):
        began = datetime.strptime(path.stem, "seg_%Y%m%dT%H%M%S%f").replace(tzinfo=UTC).timestamp() * 1000
        table = pq.read_table(path)
        times = table["ts_ms" if "ts_ms" in table.column_names else "recv_ms"].to_pylist()
        assert began - 1000 < min(times) <= max(times) < began + 61_000, path       # at the boundary a row may be in the neighbouring file


# ---------------------------------------------------------------------------------------------------- status.json
def table(section: str) -> dict[str, list[str]]:
    """The first table of a section of docs/STATUS.md: the names in the first column -> the other cells."""
    text = (ROOT / "docs" / "STATUS.md").read_text(encoding="utf-8")
    rows = {}
    for line in text.split(section, 1)[1].split("\n|", 1)[1].split("\n\n", 1)[0].splitlines()[2:]:
        first, *cells = (cell.strip() for cell in re.split(r"(?<!\\)\|", line.strip("|")))
        rows.update({name: cells for name in re.findall(r"`(\w+)`", first)})
    return rows


SECTIONS = {codes.State: "### `state`", codes.StopReason: "### `reason`", codes.Trouble: "### `error`", codes.Problem: "### `problems[]`",
            codes.Note: "### `notes[]`", codes.SourceCode: "### `sources[]`"}


@pytest.mark.parametrize("enum", SECTIONS, ids=lambda enum: enum.__name__)
def test_every_code_is_documented(enum):
    assert list(table(SECTIONS[enum])) == [str(code) for code in enum]


def test_codes_are_unique_so_that_one_translation_table_is_enough():
    every = [str(code) for enum in (codes.StopReason, codes.Trouble, codes.Action, codes.Problem, codes.Note, codes.SourceCode) for code in enum]
    assert len(every) == len(set(every))


def assert_message(message: dict, enum, extra=()):
    """Exactly the parameters docs/STATUS.md promises for this code."""
    code = enum(message["code"])
    promised = set(re.findall(r"`(\w+)`", table(SECTIONS[enum])[code][0]))
    assert set(message) == {"code", *extra} | promised


def test_status_keeps_the_contract_all_the_time(recorded):
    fields = set(table("## 3. `status.json`"))
    for status in recorded.statuses:
        assert set(status) == fields
        codes.State(status["state"])
        assert [s["id"] for s in status["sources"]] == list(reader.SOURCES)
        for source in status["sources"]:
            assert_message(source, codes.SourceCode, ("id", "ok"))
            assert source["ok"] in (True, False, None)
        for problem in status["problems"]:
            assert_message(problem, codes.Problem)
        for note in status["notes"]:
            assert_message(note, codes.Note)
        if status["reason"]:
            assert_message(status["reason"], codes.StopReason)
        if status["error"]:
            assert_message(status["error"], codes.Trouble, ("action",))
            assert status["error"]["action"] is None or codes.Action(status["error"]["action"])
    assert len({s["seq"] for s in recorded.statuses[:-2]}) == len(recorded.statuses) - 2


def test_status_goes_through_the_states_and_counts_right(recorded):
    states = list(dict.fromkeys(s["state"] for s in recorded.statuses))
    assert states == ["starting", "recording", "stopping", "stopped"]
    calm, final = recorded.statuses[170], recorded.statuses[-1]
    assert calm["notes"] == [{"code": "PAIRS_NOT_TRADING", "pairs": ["OLDUSDT"], "more": 0}]
    assert [s["ok"] for s in calm["sources"]] == [True] * 4
    assert (calm["pairs_total"], calm["pairs_live"], calm["pairs_synced"], calm["error"]) == (3, 3, 3, None)
    assert calm["pc_diff_ms"] == -7300
    assert final["reason"] == {"code": "STOP_REQUESTED"}
    assert (final["reconnects"], final["gaps"]) == (1, 3)
    assert final["error"]["code"] == "CONNECTION_DROPPED"
    today = reader.load_liquidations(reader.LIQUIDATIONS, "2026-01-01", recorded.end, data=recorded.data)
    assert final["day"] == "2026-01-01"
    assert final["liquidations_today"] == len(today)
    written = [p for p in recorded.data.rglob("*") if p.is_file() and p.suffix in (".parquet", ".csv")]
    assert final["bytes_run"] == sum(p.stat().st_size for p in written)
    assert json.loads((recorded.data / "_state" / "status.json").read_text(encoding="utf-8")) == final

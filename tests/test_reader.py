"""What a reader of the data relies on: times, ranges, empty results, old recordings, and refusing to guess."""
import shutil
from datetime import UTC, datetime, timedelta, timezone

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest

import reader
from recorder import tables
from recorder.config import BYBIT, FUTURES, OKX, SPOT
from recorder.tables import LIQ_HEADERS, REF_HEADER, SCHEMAS
from recorder.writer import Writer

MIN = 60_000
MIDNIGHT = 1_767_225_600_000            # 2026-01-01 00:00 UTC
NEVER = ("2020-01-01", "2020-01-02")


class Archive:
    """Recorded files made to order."""

    def __init__(self, data):
        self.data, self.u = data, 100
        self.writer = Writer(data, self.fail, self.fail)

    @staticmethod
    def fail(*said):
        raise AssertionError(said)

    def segment(self, minute: int, **rows) -> None:
        """One minute file per keyword (a kind of binance_futures); minute is counted from midnight and names the file."""
        self.writer.add({k: [] for k in SCHEMAS} | {f"{FUTURES}/{kind}": r for kind, r in rows.items()}, (MIDNIGHT + minute * MIN) * 1000)

    def change(self, ms: int, bids=(), asks=(), lose=0):
        """A book message at midnight + ms; lose: how many update numbers are missing before it."""
        pu = self.u + lose
        self.u = pu + 1
        return "BTCUSDT", MIDNIGHT + ms + 100, {"E": MIDNIGHT + ms, "T": MIDNIGHT + ms, "U": self.u, "u": self.u, "pu": pu,
                                                "b": [list(x) for x in bids], "a": [list(x) for x in asks]}

    def snapshot(self, ms: int, bids=(("99", "5"), ("98", "6")), asks=(("101", "7"), ("102", "8"))):
        """A snapshot as of the latest change."""
        snap = {"lastUpdateId": self.u, "E": MIDNIGHT + ms, "T": MIDNIGHT + ms, "bids": list(bids), "asks": list(asks)}
        return "BTCUSDT", MIDNIGHT + ms, "start", True, snap

    def replay(self, *ms: int) -> list:
        """The best bid at the given moments after midnight; None: the book is unknown."""
        return [book and book.top(1)[0][0] for _, book in reader.replay(FUTURES, "BTCUSDT", [MIDNIGHT + t for t in ms], self.data)]


@pytest.fixture
def archive(tmp_path):
    return Archive(tmp_path)


# ---------------------------------------------------------------------------------------------------- time
@pytest.mark.parametrize("value", [
    MIDNIGHT, float(MIDNIGHT), np.int64(MIDNIGHT), np.float64(MIDNIGHT), np.uint64(MIDNIGHT),
    "2026-01-01", "2026-01-01 00:00", "2026-01-01T00:00:00Z", "2026-01-01 03:00+03:00",
    datetime(2026, 1, 1), datetime(2026, 1, 1, tzinfo=UTC), datetime(2025, 12, 31, 19, tzinfo=timezone(timedelta(hours=-5))),
    pd.Timestamp("2026-01-01"), pd.Timestamp("2026-01-01 09:00", tz="Asia/Tokyo"), np.datetime64("2026-01-01")], ids=repr)
def test_time_in_any_form(value):
    got = reader.ms(value)
    assert got == MIDNIGHT
    assert type(got) is int


@pytest.mark.parametrize("value", [None, pd.NaT, float("nan"), np.float64("nan"), pd.NA], ids=repr)
def test_missing_time_is_an_error(value):
    with pytest.raises(ValueError):
        reader.ms(value)


def test_moments_include_both_ends():
    assert list(reader.every("2026-01-01 00:00", "2026-01-01 00:01", 30_000)) == [MIDNIGHT, MIDNIGHT + 30_000, MIDNIGHT + MIN]


# ---------------------------------------------------------------------------------------------------- nothing recorded
def test_without_data_tables_look_as_with_data(tmp_path):
    for source in reader.BOOKS:
        for kind, load in (("depth", reader.load_depth), ("snap", reader.load_snap)):
            table = load(source, "BTCUSDT", *NEVER, tmp_path)
            assert len(table) == 0
            assert table.schema.names == ["exchange", "market", *SCHEMAS[f"{source}/{kind}"].names]
    assert list(reader.load_oi("BTCUSDT", *NEVER, data=tmp_path)) == ["exchange", "market", *SCHEMAS[f"{FUTURES}/oi"].names]
    assert list(reader.load_mark("BTCUSDT", *NEVER, data=tmp_path)) == ["exchange", "market", *SCHEMAS[f"{FUTURES}/mark"].names]
    assert list(reader.load_events(*NEVER, tmp_path)) == SCHEMAS["events"].names
    for source, header in LIQ_HEADERS.items():
        assert list(reader.load_liquidations(source, *NEVER, data=tmp_path)) == header.strip().split(",")
    for source in reader.SOURCES:
        assert list(reader.load_instruments(source, MIDNIGHT, tmp_path)) == REF_HEADER.strip().split(",")
    assert list(reader.replay(FUTURES, "BTCUSDT", [MIDNIGHT], tmp_path)) == [(MIDNIGHT, None)]
    assert list(reader.replay(FUTURES, "BTCUSDT", [], tmp_path)) == []


def test_reader_and_recorder_agree_on_columns_and_types():
    for kind, schema in tables.SCHEMAS.items():
        expected = [(f.name, str(f.type).replace("item", "element")) for f in schema]
        got = [(f.name, str(f.type)) for f in reader.SCHEMAS[kind]]
        if kind == "events":                            # pandas has no integers with gaps, see the comment there
            expected = [(name, "double" if name in ("prev_u", "pu", "u") else t) for name, t in expected]
        assert got == expected, kind


# ---------------------------------------------------------------------------------------------------- ranges
def test_range_across_midnight_includes_both_ends(archive):
    for minute in range(-3, 3):
        archive.segment(minute, depth=[archive.change(minute * MIN + s * 1000) for s in (0, 30)])

    def seconds(t0, t1):
        return [(E - MIDNIGHT) // 1000 for E in reader.load_depth(FUTURES, "BTCUSDT", t0, t1, archive.data)["E"].to_pylist()]
    assert seconds(MIDNIGHT - 60_000, MIDNIGHT + 60_000) == [-60, -30, 0, 30, 60]
    assert seconds(MIDNIGHT - 59_999, MIDNIGHT + 59_999) == [-30, 0, 30]
    assert seconds("2025-12-31 23:00", "2026-01-01 01:00") == [-180, -150, -120, -90, -60, -30, 0, 30, 60, 90, 120, 150]


def test_row_that_landed_in_a_much_later_file_is_found(archive):
    """While a late connection is being replaced its rows wait in memory, up to ten minutes."""
    archive.segment(0, depth=[archive.change(0)])
    archive.segment(11, depth=[archive.change(70_000)])
    assert len(reader.load_depth(FUTURES, "BTCUSDT", MIDNIGHT + MIN, MIDNIGHT + 2 * MIN, archive.data)) == 1


def test_only_the_requested_pair_is_returned(archive):
    other = ("ETHUSDT", *archive.change(5)[1:])
    archive.segment(0, depth=[archive.change(10), other, archive.change(20)])
    table = reader.load_depth(FUTURES, "ETHUSDT", MIDNIGHT, MIDNIGHT + MIN, archive.data)
    assert table["sym"].to_pylist() == ["ETHUSDT"]


def test_open_interest_and_mark_price_as_numbers(archive):
    archive.segment(0, oi=[("BTCUSDT", MIDNIGHT, MIDNIGHT + 1, "1234.567")],
                    mark=[("BTCUSDT", MIDNIGHT + 1, MIDNIGHT, "50000.12000000", "50001.5", "-0.00001234", 1),
                          ("BTCUSDT", MIDNIGHT + 2, MIDNIGHT, "50000.13000000", "50001.5", "", 1)])
    oi, mark = (load("BTCUSDT", MIDNIGHT, MIDNIGHT + MIN, floats=True, data=archive.data) for load in (reader.load_oi, reader.load_mark))
    assert oi["oi"].tolist() == [1234.567]
    assert mark["mark"].tolist() == [50000.12, 50000.13]
    assert mark["index"].tolist() == [50001.5, 50001.5]
    assert mark["funding"].iloc[0] == -0.00001234
    assert np.isnan(mark["funding"].iloc[1]), "a rate the exchange has not sent is missing, not zero"


# ---------------------------------------------------------------------------------------------------- replay
def test_quiet_pair_keeps_its_book(archive):
    """No message for 50 minutes, and the next one continues the chain: nothing has been missed, the book is known all along."""
    archive.segment(0, depth=[archive.change(1000)], snap=[archive.snapshot(1500)])
    archive.segment(1, depth=[archive.change(61_000, bids=[("99", "4")])])
    archive.segment(50, depth=[archive.change(50 * MIN, bids=[("99.5", "1")]), archive.change(50 * MIN + 100)])
    assert archive.replay(2 * MIN, 30 * MIN, 50 * MIN - 1, 50 * MIN) == [(99.0, 4.0)] * 3 + [(99.5, 1.0)]
    assert archive.replay(2 * MIN) == [(99.0, 4.0)], "the proof lies far beyond the last requested moment"


def test_quiet_pair_that_turns_out_to_have_a_gap_is_unknown(archive):
    archive.segment(0, depth=[archive.change(1000), archive.change(2000)], snap=[archive.snapshot(1500)])
    archive.segment(50, depth=[archive.change(50 * MIN, lose=1), archive.change(50 * MIN + 100)])
    assert archive.replay(1000, 2000, 30 * MIN, 50 * MIN) == [None, None, None, None]


def test_silence_too_long_to_be_checked_is_unknown(archive):
    archive.segment(0, depth=[archive.change(1000)], snap=[archive.snapshot(1500)])
    archive.segment(1, depth=[archive.change(61_000)])
    archive.segment(200, depth=[archive.change(200 * MIN)])
    assert archive.replay(2000, 2 * MIN) == [(99.0, 5.0), None]


def test_change_with_finer_steps_than_the_book_is_applied_whole(archive):
    archive.segment(0, depth=[archive.change(1000)], snap=[archive.snapshot(1500)])
    archive.segment(1, depth=[archive.change(61_000, bids=[("99.25", "0.5")], asks=[("101", "0")]), archive.change(62_000)])
    _, book = next(reader.replay(FUTURES, "BTCUSDT", [MIDNIGHT + 61_000], archive.data))
    assert book.top() == ([(99.25, 0.5), (99.0, 5.0), (98.0, 6.0)], [(102.0, 8.0)])


def test_later_snapshot_with_an_older_number_is_ignored(archive):
    """Servers behind one address do not answer in step: the second answer may be older than the first."""
    first, second = archive.change(1000), archive.change(2000)
    fresh, stale = archive.snapshot(2100, bids=[("97", "2")]), archive.snapshot(2200, bids=[("50", "1")])
    stale[-1]["lastUpdateId"] = first[-1]["pu"] - 1
    archive.segment(0, depth=[first, second, archive.change(3000)], snap=[fresh, stale])
    assert archive.replay(2000) == [(97.0, 2.0)]


def test_levels_deeper_than_a_snapshot_survive_it():
    book = reader.Book()

    def row(bids, asks):
        columns = {name: [level[i] for level in side] for side, names in ((bids, ("bp", "bq")), (asks, ("ap", "aq")))
                   for i, name in enumerate(names)}
        return {"pdp": 0, "qdp": 0, "E": 1, "u": 1, **columns}
    book.load(row([(99, 1), (98, 1)], [(101, 1), (102, 1)]))
    assert (book.lo, book.hi) == (98, 102)
    book.apply(row([(90, 7), (98, 0), (42, 0)], [(110, 7)]))
    book.load(row([(99, 2), (97, 2)], [(101, 2)]))
    assert book.bids == {99: 2, 97: 2, 90: 7}
    assert book.asks == {101: 2, 102: 1, 110: 7}
    assert (book.lo, book.hi) == (97, 102)


# ---------------------------------------------------------------------------------------------------- never guess the source
def test_file_from_a_foreign_folder_is_refused(archive):
    archive.segment(0, depth=[archive.change(0)])
    shutil.copytree(archive.data / FUTURES, archive.data / SPOT)
    with pytest.raises(ValueError, match="wrong folder"):
        reader.load_depth(SPOT, "BTCUSDT", MIDNIGHT, MIDNIGHT + MIN, archive.data)


@pytest.mark.parametrize("call", [
    lambda: reader.load_depth("binance", "BTCUSDT", *NEVER), lambda: reader.load_depth(BYBIT, "BTCUSDT", *NEVER),
    lambda: reader.load_liquidations(SPOT, *NEVER), lambda: next(reader.replay("BTCUSDT", FUTURES, [0]))])
def test_unknown_source_is_refused(call):
    with pytest.raises(ValueError, match="must be a source"):
        call()


# ---------------------------------------------------------------------------------------------------- version 1 recordings
def test_version_1_recording_reads_as_binance_futures(archive):
    archive.segment(0, depth=[archive.change(1000)], snap=[archive.snapshot(1500)])
    archive.segment(1, depth=[archive.change(MIN, bids=[("99", "3")])])
    for path in list((archive.data / FUTURES).rglob("*.parquet")):
        old = archive.data / path.relative_to(archive.data / FUTURES)               # data/depth, without a signature inside
        old.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pq.read_table(path).replace_schema_metadata(None), old)
        path.unlink()
    assert reader.origin(old) == ("binance", "futures", old.relative_to(archive.data).parts[0], "1")
    archive.segment(2, depth=[archive.change(2 * MIN)])                              # the current version carries on
    table = reader.load_depth(FUTURES, "BTCUSDT", MIDNIGHT, MIDNIGHT + 5 * MIN, archive.data)
    assert table["exchange"].to_pylist() == ["binance"] * 3
    assert archive.replay(1000, MIN) == [(99.0, 5.0), (99.0, 3.0)]


def test_recording_present_in_both_layouts_is_read_once(archive):
    archive.segment(0, depth=[archive.change(0), archive.change(10)])
    shutil.copytree(archive.data / FUTURES / "depth", archive.data / "depth")
    assert len(reader.load_depth(FUTURES, "BTCUSDT", MIDNIGHT, MIDNIGHT + MIN, archive.data)) == 2


# ---------------------------------------------------------------------------------------------------- CSV
def liquidations(data, source, name, *rows):
    path = data / source / "liquidations" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(LIQ_HEADERS[source] + "".join(rows), encoding="utf-8", newline="")
    return path


def bybit_row(ms, pair="BTCUSDT", qty="1.50"):
    return f"bybit,futures,,{pair},Buy,{qty},100,long,BTC,{qty},{pair},{MIDNIGHT + ms},{MIDNIGHT + ms},{MIDNIGHT + ms}\n"


def okx_row(ms, late=0, qty=""):
    return f"okx,futures,,BTC-USDT-SWAP,sell,long,1,100,0,,SWAP,BTC-USDT,BTC-USDT,long,BTC,{qty},BTCUSDT,{MIDNIGHT + ms - late},{MIDNIGHT + ms}\n"


def test_liquidations_of_several_exchanges_in_order_of_arrival(tmp_path):
    liquidations(tmp_path, BYBIT, "2026-01-01.csv", bybit_row(1000), bybit_row(5000, "ETHUSDT"))
    liquidations(tmp_path, BYBIT, "2026-01-01_2.csv", bybit_row(3000, qty="0.10"))
    liquidations(tmp_path, OKX, "2026-01-01.csv", okx_row(2000, late=40_000_000), okx_row(4000, qty="0.01"))
    df = reader.load_liquidations([BYBIT, OKX], MIDNIGHT, MIDNIGHT + MIN, data=tmp_path)
    assert (df["recv_ms"] - MIDNIGHT).tolist() == [1000, 2000, 3000, 4000, 5000]
    assert df["exchange"].tolist() == ["bybit", "okx", "bybit", "okx", "bybit"]
    assert df["qty"].iloc[[0, 2]].tolist() == ["1.50", "0.10"], "the exchange's own text"
    assert df["E"].isna().tolist() == [False, True, False, True, False]
    df = reader.load_liquidations([BYBIT, OKX], MIDNIGHT + 1000, MIDNIGHT + 4999, pair="BTCUSDT", floats=True, data=tmp_path)
    assert df["derived_qty"].fillna(-1).tolist() == [1.5, -1, 0.1, 0.01]


def test_damaged_lines_are_skipped_with_a_warning(tmp_path):
    path = liquidations(tmp_path, BYBIT, "2026-01-01.csv", bybit_row(1000), "bybit,futures,,BTC\n", "\0" * 100 + bybit_row(2000), bybit_row(3000))
    with open(path, "ab") as f:
        f.write(bybit_row(4000).encode()[:-5])
    with pytest.warns(UserWarning, match="3 damaged places, 3 intact rows"):
        df = reader.load_liquidations(BYBIT, MIDNIGHT, MIDNIGHT + MIN, data=tmp_path)
    assert (df["recv_ms"] - MIDNIGHT).tolist() == [1000, 2000, 3000]


def test_version_1_liquidations_are_read_together_with_new_ones(tmp_path):
    (tmp_path / "liquidations").mkdir()
    (tmp_path / "liquidations" / "2025-12-31.csv").write_text(
        f"time_utc,symbol,side,price,E,T,recv_ms\nx,BTCUSDT,SELL,1.0,{MIDNIGHT - 5},{MIDNIGHT - 5},{MIDNIGHT + 20}\n", encoding="utf-8")
    values = ["BTCUSDT", "BUY", "1", "1", "1", "1", "1", "FILLED", "LIMIT", "IOC", "", "", "short", "BTC", "1", "BTCUSDT"]
    liquidations(tmp_path, FUTURES, "2026-01-01.csv", ",".join(["binance", "futures", "", *values, *[str(MIDNIGHT + 30)] * 3]) + "\n")
    df = reader.load_liquidations(FUTURES, MIDNIGHT, MIDNIGHT + MIN, data=tmp_path)
    assert df[["exchange", "side"]].values.tolist() == [["binance", "SELL"], ["binance", "BUY"]]
    assert df["derived_position"].isna().tolist() == [True, False]


def test_contract_list_in_force_at_a_moment(tmp_path):
    folder = tmp_path / OKX / "instruments"
    folder.mkdir(parents=True)
    for name, status in (("2026-01-01T100000", "old"), ("2026-01-01T120000", "new")):
        (folder / f"{name}.csv").write_text(REF_HEADER + f"okx,futures,1,BTC-USDT-SWAP,{status}" + "," * 15 + "\n", encoding="utf-8")

    def status(t):
        return reader.load_instruments(OKX, t, tmp_path)["status"].tolist()
    assert status("2026-01-01 11:59") == ["old"]
    assert status("2026-01-01 12:00") == ["new"]
    assert status("2026-01-01 09:00") == ["old"], "nothing earlier exists: the first one is the closest"

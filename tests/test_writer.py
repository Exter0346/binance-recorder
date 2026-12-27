"""The files: they appear whole or not at all, are never overwritten, and trouble with the disk neither loses nor reorders rows."""
import ctypes
import os
from datetime import UTC, datetime
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest

import reader
from recorder import config, writer
from recorder.config import BYBIT, FUTURES, OKX, SPOT
from recorder.tables import LIQ_HEADERS, SCHEMAS
from recorder.writer import Writer

DEPTH, SPOT_DEPTH, OI = f"{FUTURES}/depth", f"{SPOT}/depth", f"{FUTURES}/oi"


def us(text: str) -> int:
    return round(datetime.fromisoformat(text).replace(tzinfo=UTC).timestamp() * 1e6)


MINUTE = us("2026-01-01 10:00:00")
DAY = "2026-01-01"


class Rig:
    """A Writer, everything it has said and the clock it looks at."""

    def __init__(self, data, monkeypatch):
        self.data, self.said, self.broken, self.t = data, [], [], 0.0
        self.writer = Writer(data, lambda *a: self.said.append(a), lambda *a: self.broken.append(a))
        monkeypatch.setattr(writer, "time", SimpleNamespace(monotonic=lambda: self.t))

    def files(self, folder="") -> list[str]:
        return sorted(p.relative_to(self.data / folder).as_posix() for p in (self.data / folder).rglob("*") if p.is_file())

    def kinds(self) -> list[str]:
        return [kind for kind, *_ in self.said]

    def ids(self, kind=DEPTH) -> list[list[int]]:
        """Update numbers in every segment, in the order of the names."""
        return [pq.read_table(self.data / kind / name)["u"].to_pylist() for name in self.files(kind)]


@pytest.fixture
def rig(tmp_path, monkeypatch):
    return Rig(tmp_path, monkeypatch)


def change(u, sym="BTCUSDT", price="100.50"):
    ms = 1_767_225_600_000 + u
    return sym, ms, {"E": ms, "T": ms, "U": u, "u": u, "pu": u - 1, "b": [[price, "1.000"]], "a": []}


def buf(rows, kind=DEPTH):
    return {k: [] for k in SCHEMAS} | {kind: rows}


def disk_full(*_, **__):
    raise OSError(28, "No space left on device")


# ---------------------------------------------------------------------------------------------------- segments
def test_segment_gets_its_name_only_when_it_is_complete(rig, monkeypatch):
    seen, replace = [], os.replace

    def spy(part, final):
        seen.append((rig.files(), pq.read_table(part)["u"].to_pylist()))
        replace(part, final)
    monkeypatch.setattr(writer.os, "replace", spy)
    rig.writer.add(buf([change(1), change(2)]))
    assert rig.files() == []
    rig.writer.add(buf([change(3)]), MINUTE)
    name = f"{DEPTH}/2026-01-01/10/seg_20260101T100000000000.parquet"
    assert seen == [([name + ".part"], [1, 2, 3])]
    assert rig.files() == [name]


@pytest.mark.parametrize("began, path", [
    ("2025-12-31 23:59:59.999999", "2025-12-31/23/seg_20251231T235959999999.parquet"),
    ("2026-01-01 00:00:00", "2026-01-01/00/seg_20260101T000000000000.parquet"),
    ("2026-02-28 09:07:00.000120", "2026-02-28/09/seg_20260228T090700000120.parquet")])
def test_segment_is_named_after_the_beginning_of_its_minute_in_utc(rig, began, path):
    rig.writer.add(buf([change(1)]), us(began))
    assert rig.files(DEPTH) == [path]


def test_existing_segment_is_never_overwritten(rig):
    rig.writer.add(buf([change(1)]), MINUTE)
    rig.writer.add(buf([change(2)]), MINUTE)
    assert rig.files(DEPTH) == ["2026-01-01/10/seg_20260101T100000000000.parquet", "2026-01-01/10/seg_20260101T100000000001.parquet"]
    assert rig.ids() == [[1], [2]]


def test_minutes_the_disk_has_refused_are_written_later_in_order_and_under_their_own_names(rig, monkeypatch):
    with monkeypatch.context() as m:
        m.setattr(writer.pq, "write_table", disk_full)
        for i in range(3):
            rig.writer.add(buf([change(10 * i + 1), change(10 * i + 2)]), MINUTE + i * 60_000_000)
        assert rig.writer.failed == {FUTURES}
        assert rig.files(DEPTH) == []
    rig.writer.add(buf([change(31)]), MINUTE + 3 * 60_000_000)
    assert [name.partition("T")[2][:6] for name in rig.files(DEPTH)] == ["100000", "100100", "100200", "100300"]
    assert rig.ids() == [[1, 2], [11, 12], [21, 22], [31]]
    assert rig.kinds() == ["WRITE_ERROR"], "one line in the journal per outage, not one per attempt"
    assert not rig.writer.failed


def test_write_that_fails_halfway_leaves_no_segment_and_is_repeated(rig, monkeypatch):
    def torn(table, part, **_):
        with open(part, "wb") as f:
            f.write(b"PAR1 half of the data")
        disk_full()
    with monkeypatch.context() as m:
        m.setattr(writer.pq, "write_table", torn)
        rig.writer.add(buf([change(1)]), MINUTE)
    assert all(name.endswith(".part") for name in rig.files(DEPTH))
    rig.writer.save_ready()
    assert rig.ids() == [[1]]


def test_segment_taken_away_right_after_it_is_ready_is_not_written_twice(rig, monkeypatch):
    """Once the file has its final name the minute is done, whatever a backup program or an antivirus does to the file next."""
    replace, saved = os.replace, []

    def replace_and_move(part, final):
        saved.append(os.path.basename(final))
        replace(part, rig.data / "elsewhere.parquet")
    monkeypatch.setattr(writer.os, "replace", replace_and_move)
    rig.writer.add(buf([change(1)]), MINUTE)
    rig.writer.save_ready()
    assert len(saved) == 1
    assert not rig.said
    assert rig.writer.total == (rig.data / "elsewhere.parquet").stat().st_size


def test_one_source_that_cannot_be_written_does_not_hold_back_the_others(rig, monkeypatch):
    write = pq.write_table

    def no_spot(table, part, **options):
        if SPOT in part:
            disk_full()
        write(table, part, **options)
    monkeypatch.setattr(writer.pq, "write_table", no_spot)
    rig.writer.add({**buf([change(1)]), SPOT_DEPTH: [change(1)]}, MINUTE)
    assert rig.files() == [f"{DEPTH}/2026-01-01/10/seg_20260101T100000000000.parquet"]
    assert rig.writer.failed == {SPOT}


def test_data_above_the_memory_limit_is_dropped_oldest_first_and_reported(rig, monkeypatch):
    monkeypatch.setitem(config.UNSAVED_MAX, FUTURES, 1000)
    with monkeypatch.context() as m:
        m.setattr(writer.pq, "write_table", disk_full)
        for i in range(8):
            rig.writer.add(buf([change(10 * i + n) for n in range(1, 4)]), MINUTE + i * 60_000_000)
    rig.writer.save_ready()
    kept, dropped = rig.ids(), rig.kinds().count("DROPPED")
    assert 0 < len(kept) < 8
    assert dropped == 8 - len(kept)
    assert kept[-1] == [71, 72, 73]
    assert set(rig.broken) == {(FUTURES, "BTCUSDT", "dropped")}, "the chain on disk is broken: the pair needs a new snapshot"


def test_rows_are_grouped_by_pair_and_keep_their_order(rig):
    rig.writer.add(buf([change(5, "ETHUSDT"), change(1), change(6, "ETHUSDT")]))
    rig.writer.add(buf([change(2), change(4, "AAAUSDT"), change(3)]), MINUTE)
    table = pq.read_table(rig.data / DEPTH / rig.files(DEPTH)[0])
    assert list(zip(table["sym"].to_pylist(), table["u"].to_pylist())) == [
        ("AAAUSDT", 4), ("BTCUSDT", 1), ("BTCUSDT", 2), ("BTCUSDT", 3), ("ETHUSDT", 5), ("ETHUSDT", 6)]


def test_bad_row_does_not_take_its_neighbours_with_it(rig):
    rig.writer.add(buf([change(1), change(2, price="1e40"), change(3), change(1, "ETHUSDT")]), MINUTE)
    assert rig.ids() == [[1, 3, 1]]
    kind, detail, sym, src = rig.said[0]
    assert (kind, sym, src) == ("RAW_DEPTH", "BTCUSDT", FUTURES)
    assert '"1e40"' in detail
    assert rig.broken == [(FUTURES, "BTCUSDT", "overflow")]


def test_event_with_an_impossible_number_is_kept_as_text(rig):
    rig.writer.add(buf([(1, FUTURES, "BTCUSDT", "GAP", "why", 2 ** 70, 1, 2), (2, FUTURES, None, "STOP", "", None, None, None)], "events"), MINUTE)
    first, second = pq.read_table(rig.data / "events" / rig.files("events")[0]).to_pylist()
    assert first["kind"] == "GAP"
    assert str(2 ** 70) in first["detail"]
    assert second["kind"] == "STOP"


def test_file_tells_what_it_holds(rig):
    rig.writer.add({**buf([change(1)]), SPOT_DEPTH: [change(1)], OI: [("BTCUSDT", 1, 2, "3.5")],
                    "events": [(1, FUTURES, None, "START", "", None, None, None)]}, MINUTE)
    origins = {name.rsplit("/", 3)[0]: reader.origin(rig.data / name) for name in rig.files()}
    assert origins == {DEPTH: ("binance", "futures", "depth", "2"), SPOT_DEPTH: ("binance", "spot", "depth", "2"),
                       OI: ("binance", "futures", "oi", "2"), "events": ("all", "all", "events", "2")}


def test_start_sets_unfinished_files_aside_and_counts_the_rest(rig):
    rig.writer.add(buf([change(1)]), MINUTE)
    left = rig.data / DEPTH / DAY / "10" / "seg_20260101T100100000000.parquet.part"
    left.write_bytes(b"torn")
    lines = LIQ_HEADERS[FUTURES] + "x\n" * 3
    (rig.data / FUTURES / "liquidations").mkdir()
    (rig.data / FUTURES / "liquidations" / f"{DAY}.csv").write_text(lines, encoding="utf-8", newline="")
    fresh = Writer(rig.data, lambda *a: None, lambda *a: None)
    fresh.scan()
    assert not left.exists()
    assert (left.parent / (left.name + ".orphan")).read_bytes() == b"torn"
    assert fresh.total == fresh.day_bytes[DAY] == sum((rig.data / name).stat().st_size for name in rig.files())
    assert fresh.liq_day[FUTURES, DAY] == 3
    assert len(reader.load_depth(FUTURES, "BTCUSDT", DAY, "2026-01-02", rig.data)) == 1


def test_every_contract_list_is_a_file_of_its_own(rig):
    for text in ("first\n", "second\n"):
        rig.writer.save_ref(OKX, MINUTE, text)
    folder = rig.data / OKX / "instruments"
    assert {p.name: p.read_text() for p in folder.iterdir()} == {"2026-01-01T100000.csv": "first\n", "2026-01-01T100001.csv": "second\n"}


# ---------------------------------------------------------------------------------------------------- liquidations
def liq(n: int, src=BYBIT, day=DAY):
    return src, day, f"bybit,futures,,BTCUSDT,Buy,{n},1,long,BTC,{n},BTCUSDT,{n},{n},{n}\n"


def numbers(path) -> list[int]:
    """Liquidations in a file, after checking its header."""
    header, *rows = path.read_text(encoding="utf-8").splitlines(keepends=True)
    assert header == LIQ_HEADERS[BYBIT]
    assert all(row.endswith("\n") for row in rows)
    return [int(row.rsplit(",", 1)[1]) for row in rows]


@pytest.fixture
def folder(rig):
    (rig.data / BYBIT / "liquidations").mkdir(parents=True)
    return rig.data / BYBIT / "liquidations"


def open_exclusively(path):
    """What a spreadsheet does to a file it shows. -> a function that closes it."""
    k = ctypes.WinDLL("kernel32", use_last_error=True)
    k.CreateFileW.restype, k.CloseHandle.argtypes = ctypes.c_void_p, [ctypes.c_void_p]
    handle = k.CreateFileW(str(path), 0x80000000, 0, None, 3, 0, None)
    assert handle not in (None, ctypes.c_void_p(-1).value)
    return lambda: k.CloseHandle(handle)


def test_liquidations_are_appended_under_a_single_header(rig, folder):
    rig.writer.add_liq([liq(1), liq(2)])
    rig.writer.add_liq([liq(3), liq(4, day="2026-01-02")])
    assert numbers(folder / f"{DAY}.csv") == [1, 2, 3]
    assert numbers(folder / "2026-01-02.csv") == [4]
    assert rig.writer.liq_day[BYBIT, DAY] == 3


@pytest.mark.parametrize("tail", [b"bybit,futures,,BTCUSDT,Buy,7", b"bybit,fut" + b"\0" * 500, b"\0" * 70])
def test_line_torn_by_a_power_cut_is_removed_before_appending(rig, folder, tail):
    rig.writer.add_liq([liq(1)])
    with open(folder / f"{DAY}.csv", "ab") as f:
        f.write(tail)
    rig.writer.add_liq([liq(2)])
    assert numbers(folder / f"{DAY}.csv") == [1, 2]
    assert rig.kinds() == ["LIQ_TORN_LINE"]


def test_file_with_other_columns_is_left_alone(rig, folder):
    (folder / f"{DAY}.csv").write_text("time,symbol\n1,BTCUSDT\n")
    rig.writer.add_liq([liq(1)])
    rig.writer.add_liq([liq(2)])
    assert (folder / f"{DAY}.csv").read_text() == "time,symbol\n1,BTCUSDT\n"
    assert numbers(folder / f"{DAY}_2.csv") == [1, 2]


def test_file_open_in_another_program_is_waited_for_and_then_bypassed(rig, folder):
    rig.writer.add_liq([liq(1)])
    close = open_exclusively(folder / f"{DAY}.csv")
    try:
        rig.writer.add_liq([liq(2)])
        rig.t += 29
        rig.writer.add_liq([liq(3)])
        assert not (folder / f"{DAY}_2.csv").exists()
        assert rig.writer.liq_waiting == {BYBIT}
        rig.t += 2
        rig.writer.add_liq([liq(4)])
        assert not rig.writer.liq_waiting
        rig.writer.add_liq([liq(5)])                    # no more waiting while the file stays busy
        assert numbers(folder / f"{DAY}_2.csv") == [2, 3, 4, 5]
    finally:
        close()
    rig.writer.add_liq([liq(6)])
    assert numbers(folder / f"{DAY}.csv") == [1, 6]
    assert rig.kinds() == ["LIQ_BUSY"]


def test_at_the_stop_a_busy_file_is_bypassed_at_once(rig, folder):
    rig.writer.add_liq([liq(1)])
    close = open_exclusively(folder / f"{DAY}.csv")
    try:
        rig.writer.add_liq([liq(2)], final=True)
    finally:
        close()
    assert numbers(folder / f"{DAY}_2.csv") == [2]
    assert not rig.writer.liq


def test_append_that_failed_is_undone_and_repeated(rig, folder, monkeypatch):
    rig.writer.add_liq([liq(1)])
    with monkeypatch.context() as m:
        m.setattr(writer.os, "fsync", disk_full)
        rig.writer.add_liq([liq(2)])
        assert numbers(folder / f"{DAY}.csv") == [1]
    rig.writer.add_liq([liq(3)])
    assert numbers(folder / f"{DAY}.csv") == [1, 2, 3]

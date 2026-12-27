"""The total recorded time: which minutes count, nothing counts twice, and damaged files do no harm."""
import json
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import recorded_time
from recorded_time import HOUR, MINUTE, Recording, add_history, earlier, minute_at, minutes, read_history, union
from recorder.config import FUTURES
from recorder.tables import SCHEMAS
from recorder.writer import Writer

MIDNIGHT = 1_767_225_600_000            # 2026-01-01 00:00 UTC
DEPTH, OLD = f"{FUTURES}/depth", "depth"        # the current layout and version 1


def at(*pairs: tuple[int, int]) -> list[tuple[int, int]]:
    """Intervals given in minutes after midnight."""
    return [(MIDNIGHT + a * MINUTE, MIDNIGHT + b * MINUTE) for a, b in pairs]


def put(data, *names: str, root: str = DEPTH) -> None:
    """Empty files: nothing but the name matters. The folder gets a new time of change, as if it had not happened at once."""
    for name in names:
        folder = data / root / f"{name[4:8]}-{name[8:10]}-{name[10:12]}" / name[13:15]
        folder.mkdir(parents=True, exist_ok=True)
        changed = folder.stat().st_mtime_ns
        (folder / name).touch()
        os.utime(folder, ns=(changed, changed + 1_000_000))


@pytest.fixture(autouse=True)
def now(monkeypatch):
    """A clock that stands still: the hour from 12:00 is not over, all before it are."""
    monkeypatch.setattr(recorded_time.time, "time_ns", lambda: (MIDNIGHT + 12 * HOUR + 30 * MINUTE) * 1_000_000)


# ---------------------------------------------------------------------------------------------------- intervals
@pytest.mark.parametrize("given, joined", [
    ([], []),
    ([(0, 1), (2, 3)], [(0, 1), (2, 3)]),
    ([(2, 3), (0, 1), (1, 2)], [(0, 3)]),                   # adjacent, in any order
    ([(0, 5), (1, 2), (4, 7)], [(0, 7)]),                   # one inside another, overlapping
    ([(0, 1), (0, 1)], [(0, 1)]),
    ([(3, 3), (5, 4)], []),                                 # empty
    ([(1439, 1440), (1440, 1441)], [(1439, 1441)]),         # across midnight
])
def test_union(given, joined):
    assert union(at(*given)) == at(*joined)


# ---------------------------------------------------------------------------------------------------- names of files
@pytest.mark.parametrize("name, covered", [
    ("seg_20260101T000000000000.parquet", [(0, 1)]),
    ("seg_20260101T000059999999.parquet", [(0, 1)]),        # the recording started at the end of this minute
    ("seg_20260101T115900000123.parquet", [(719, 720)]),
    ("seg_20260101T235900000123.parquet", [(1439, 1440)]),
    ("seg_20260101T000100000000.parquet.part", []),
    ("seg_20260101T000100000000.parquet.part.orphan", []),
    ("seg_20260101T006100000000.parquet", []),              # there is no minute 61
    ("seg_20260101T000100.parquet", []),                    # an early file, but damaged
])
@pytest.mark.parametrize("root", [DEPTH, OLD])
def test_minute_of_a_file(tmp_path, name, covered, root):
    put(tmp_path, name, root=root)
    assert Recording(tmp_path).scan() == at(*covered)


def test_file_written_by_the_recorder(tmp_path):
    row = "BTCUSDT", MIDNIGHT, {"E": MIDNIGHT, "T": MIDNIGHT, "U": 1, "u": 1, "pu": 0, "b": [["99", "5"]], "a": []}
    writer = Writer(tmp_path, print, print)
    for minute in 58, 59, 60, 62:
        writer.add({k: [] for k in SCHEMAS} | {DEPTH: [row]}, (MIDNIGHT + minute * MINUTE) * 1000 + 345)
    assert Recording(tmp_path).scan() == at((58, 61), (62, 63))


@pytest.mark.parametrize("stamp", ["000500", "002000"])     # named after the start or after the end
def test_early_file_of_many_minutes(tmp_path, stamp):
    folder = tmp_path / OLD / "2026-01-01" / "00"
    folder.mkdir(parents=True)
    times = pa.table({"sym": ["A", "B"] * 3, "recv_ms": [MIDNIGHT + int(m * MINUTE) for m in (5.1, 9.9, 10, 12.5, 18, 19.9)]})
    pq.write_table(times, folder / f"seg_20260101T{stamp}.parquet", row_group_size=2)
    assert Recording(tmp_path).scan() == at((5, 13), (18, 20))      # nothing was received in between


def test_same_minute_in_both_layouts_counts_once(tmp_path):
    put(tmp_path, "seg_20260101T000100000000.parquet", "seg_20260101T000200000000.parquet")
    put(tmp_path, "seg_20260101T000200000000.parquet", "seg_20260101T000300000000.parquet", root=OLD)
    assert minutes(Recording(tmp_path).scan()) == 3


def test_unrelated_folders_do_no_harm(tmp_path):
    for name in "2026-01-01/tmp", "2026-99-99/00", "copy/00", "_x-y":
        (tmp_path / DEPTH / name).mkdir(parents=True)
    put(tmp_path, "seg_20260101T000100000000.parquet")
    assert Recording(tmp_path).scan() == at((1, 2))
    assert Recording(tmp_path / "nothing here").scan() == []


# ---------------------------------------------------------------------------------------------------- repeated scans
def test_new_files_are_noticed(tmp_path):
    put(tmp_path, "seg_20260101T100000000000.parquet", "seg_20260101T120000000000.parquet")
    recording = Recording(tmp_path, tmp_path / "cache.json")
    assert minutes(recording.scan()) == 2
    put(tmp_path, "seg_20260101T120100000000.parquet")                  # the current hour
    assert minutes(recording.scan()) == 3
    put(tmp_path, "seg_20260101T100100000000.parquet")                  # an hour that is over and remembered
    assert minutes(recording.scan()) == 4
    put(tmp_path, "seg_20260102T000000000000.parquet")                  # the next day
    assert minutes(recording.scan()) == 5
    assert minutes(Recording(tmp_path, tmp_path / "cache.json").scan()) == 5


def test_only_the_current_hour_is_listed_again(tmp_path, monkeypatch):
    """However much has been recorded: three days here, with a file for every minute."""
    names = [f"seg_{day}T{h:02}{m:02}00000000.parquet" for day in (20251230, 20251231, 20260101) for h in range(13) for m in range(60)]
    for name in names:
        folder = tmp_path / DEPTH / f"{name[4:8]}-{name[8:10]}-{name[10:12]}" / name[13:15]
        folder.mkdir(parents=True, exist_ok=True)
        (folder / name).touch()
    listed, listdir = [], os.listdir
    monkeypatch.setattr(recorded_time.os, "listdir", lambda path: listed.append(path) or listdir(path))
    recording = Recording(tmp_path, tmp_path / "cache.json")
    assert minutes(recording.scan()) == len(names)
    assert len(listed) == 3 * 13
    for again in recording, Recording(tmp_path, tmp_path / "cache.json"):
        listed.clear()
        assert minutes(again.scan()) == len(names)
        assert [path[-13:].replace(os.sep, "/") for path in listed] == ["2026-01-01/12"]


@pytest.mark.parametrize("text", ["", "{", "[]", "null", "7", '{"format": 1}', '{"format": 2, "hours": {}}', '{"format": 1, "hours": [1]}',
                                  '{"format": 1, "hours": {"a": 1}}', '{"format": 1, "hours": {"a": [1.5, []]}}', "\0\0\0"])
def test_damaged_cache_is_ignored(tmp_path, text):
    put(tmp_path, "seg_20260101T100000000000.parquet")
    cache = tmp_path / "cache.json"
    cache.write_text(text)
    assert minutes(Recording(tmp_path, cache).scan()) == 1
    assert json.loads(cache.read_bytes())["format"] == 1                # replaced with a good one


# ---------------------------------------------------------------------------------------------------- earlier recordings
def test_overlap_with_earlier_recordings_counts_once(tmp_path):
    history = tmp_path / "_state" / "recorded_history.json"
    assert earlier(history) == []                                       # there is no file yet
    add_history(history, "one", "", at((0, 10), (20, 30)))
    add_history(history, "two", "overlaps with the first", at((5, 15)))
    put(tmp_path, "seg_20260101T001400000000.parquet", "seg_20260101T001500000000.parquet")
    assert earlier(history) == at((0, 15), (20, 30))
    assert union(Recording(tmp_path).scan() + earlier(history)) == at((0, 16), (20, 30))


def test_current_minute_counts_once(tmp_path):
    """The window adds the minute being recorded; as soon as its file is on disk, that is the same minute."""
    put(tmp_path, "seg_20260101T120000000000.parquet")
    recording, second = Recording(tmp_path), MIDNIGHT + 12 * HOUR + MINUTE + 7000
    assert minutes(union([*recording.scan(), minute_at(second)])) == 2
    put(tmp_path, "seg_20260101T120100000000.parquet")
    assert minutes(union([*recording.scan(), minute_at(second)])) == 2


@pytest.mark.parametrize("text", ["", "{", "[]", "null", "7", "\0\0\0", '{"format": 1}', '{"format": 9, "entries": []}', '{"format": 1, "entries": [3]}',
                                  '{"format": 1, "entries": [{"label": "x"}]}', '{"format": 1, "entries": [{"covered": [[1]]}]}',
                                  '{"format": 1, "entries": [{"covered": [["2026-01-01", "2026-01-02"]]}]}',
                                  '{"format": 1, "entries": [{"covered": [[0, Infinity]]}]}'])
def test_damaged_history_is_empty_but_not_overwritten(tmp_path, text):
    history = tmp_path / "recorded_history.json"
    history.write_text(text)
    assert earlier(history) == []
    with pytest.raises(ValueError):
        add_history(history, "new", "", at((0, 1)))
    assert history.read_text() == text


def test_import(tmp_path, monkeypatch, capsys):
    history, old = tmp_path / "_state" / "recorded_history.json", tmp_path / "old"
    monkeypatch.setattr(recorded_time, "HISTORY", history)

    def run(*args):
        monkeypatch.setattr(sys, "argv", ["recorded_time.py", "import", *map(str, args)])
        recorded_time.main()
    with pytest.raises(SystemExit, match="1"):                          # nothing is recorded there
        run(old)
    assert not history.exists()
    put(old, "seg_20260101T000100000000.parquet", root=OLD)
    run(old, "--label", "Old PC", "--note", "spring")
    put(old, "seg_20260101T000200000000.parquet", root=OLD)
    run(old, "--label", "Old PC", "--note", "spring")                   # the same name: replaced, not added
    assert read_history(history) == [{"label": "Old PC", "note": "spring", "covered": at((1, 3))}]
    assert "All earlier recordings together: 0.0 h" in capsys.readouterr().out
    history.write_text("{")
    with pytest.raises(SystemExit, match="1"):
        run(old)
    assert history.read_text() == "{"

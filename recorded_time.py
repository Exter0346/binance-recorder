"""How much time has been recorded in total: this data folder together with earlier recordings kept elsewhere.

A minute counts if there is order-book data of the main source, Binance futures, for it. Covered time is a list of intervals
[start, end) in Unix milliseconds, and lists are joined with union(), so a minute found in two places counts once.

The window reads the minutes of the data folder from the names of its files. The time covered by earlier recordings comes from
data/_state/recorded_history.json (docs/STATUS.md). To add another data folder of this program, of the current or the version 1 layout:

    python recorded_time.py import D:\\old\\data --label "Old PC"

Only the times are taken over, the files stay where they are. Importing with the same label again replaces the entry.
"""
import argparse
import json
import os
import re
import time
from collections.abc import Iterable
from datetime import UTC, datetime
from operator import index
from pathlib import Path

from recorder.config import DATA_DIR, FUTURES

HISTORY = DATA_DIR / "_state" / "recorded_history.json"
CACHE = DATA_DIR / "_state" / "recorded_time.json"
FORMAT = 1                                  # of both files
MINUTE, HOUR = 60_000, 3_600_000
LATE = 10 * MINUTE                          # after the end of an hour its folder may still change for this long
SEGMENT = re.compile(r"seg_(\d{8}T\d{6})(\d{6})?\.parquet")

Interval = tuple[int, int]


# ---------------------------------------------------------------------------------------------------- intervals
def union(intervals: Iterable[Interval]) -> list[Interval]:
    """Sorted, without overlaps; adjacent intervals are merged, empty ones dropped."""
    out = []
    for a, b in sorted(intervals):
        if out and a <= out[-1][1]:
            out[-1] = out[-1][0], max(b, out[-1][1])
        elif a < b:
            out.append((a, b))
    return out


def minute_at(ms: int) -> Interval:
    return ms // MINUTE * MINUTE, ms // MINUTE * MINUTE + MINUTE


def minutes(covered: list[Interval]) -> int:
    """The length of a union()."""
    return sum(b - a for a, b in covered) // MINUTE


def from_json(pairs: list) -> list[Interval]:
    return union((index(a), index(b)) for a, b in pairs)        # index() refuses everything but whole numbers


def write_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


# ---------------------------------------------------------------------------------------------------- the data folder
def utc_ms(text: str, pattern: str) -> int:
    return int(datetime.strptime(text, pattern).replace(tzinfo=UTC).timestamp()) * 1000


def segment(folder: str, name: str) -> list[Interval]:
    """The time covered by a file; nothing if it is not a finished segment.

    One file is one minute and is named after its beginning. Some version 1 files are named after their end instead, which cannot be told
    from the name: a run of such files is counted at its full length, but a minute late."""
    m = SEGMENT.fullmatch(name)
    try:
        if not m:
            return []
        if m[2]:
            return [minute_at(utc_ms(m[1], "%Y%m%dT%H%M%S"))]
        return long_segment(os.path.join(folder, name))
    except (OSError, ValueError):           # an impossible date, a damaged file
        return []


def long_segment(path: str) -> list[Interval]:
    """Names without microseconds belong to early files of up to 15 minutes, named after their start or their end: only the file itself
    knows. Its footer has the first and the last arrival time of every row group, so nothing else is read."""
    import pyarrow.parquet as pq  # the current layout does without it

    with pq.ParquetFile(path) as f:
        meta = f.metadata
        column = [meta.schema.column(i).path for i in range(meta.num_columns)].index("recv_ms")
        times = [meta.row_group(i).column(column).statistics for i in range(meta.num_row_groups)]
        return [(minute_at(t.min)[0], minute_at(t.max)[1]) for t in times if t and t.has_min_max]


def folders(path: str) -> list[str]:
    try:
        with os.scandir(path) as entries:
            return sorted(e.name for e in entries if e.is_dir())
    except OSError:                         # not there
        return []


class Recording:
    """The time covered by a data folder. The first scan() looks at all of it, the next ones only at the last two days.

    An hour that is over is remembered, in the cache file too, until its folder changes."""

    def __init__(self, data: Path, cache: Path | None = None):
        self.data, self.cache = data, cache
        self.days: dict[str, list[Interval]] = {}
        self.hours: dict[str, tuple[int, list[Interval]]] = {}      # folder -> (when it last changed, what it covers)
        self.unsaved = False
        try:
            stored = json.loads(cache.read_bytes()) if cache else {}
            if stored and stored["format"] == FORMAT:
                self.hours = {key: (index(changed), from_json(covered)) for key, (changed, covered) in stored["hours"].items()}
        except (OSError, ValueError, KeyError, TypeError, AttributeError):      # the first start, or the file is damaged
            pass

    def scan(self) -> list[Interval]:
        now = time.time_ns() // 1_000_000
        for root in (f"{FUTURES}/depth", "depth"):      # the second one is the version 1 layout
            days = [name for name in folders(os.path.join(self.data, root)) if name[4:5] == "-"]
            for name in days:
                day = f"{root}/{name}"
                if day not in self.days or name in days[-2:]:
                    self.days[day] = union(x for hour in folders(os.path.join(self.data, day)) for x in self.hour(day, hour, now))
        self.save()
        return union(x for covered in self.days.values() for x in covered)

    def hour(self, day: str, name: str, now: int) -> list[Interval]:
        key = f"{day}/{name}"
        path = os.path.join(self.data, key)
        try:
            end = utc_ms(key[-13:], "%Y-%m-%d/%H") + HOUR
            changed = os.stat(path).st_mtime_ns         # before the listing: what is added meanwhile will be noticed next time
            if key in self.hours and self.hours[key][0] == changed:
                return self.hours[key][1]
            covered = union(x for file in os.listdir(path) for x in segment(path, file))
        except (OSError, ValueError):       # gone, or not an hour at all
            return []
        if now > end + LATE:
            self.hours[key] = changed, covered
            self.unsaved = True
        return covered

    def save(self) -> None:
        if self.cache and self.unsaved:
            try:
                write_json(self.cache, {"format": FORMAT, "hours": self.hours})
                self.unsaved = False
            except OSError:                 # the next scan will try again
                pass


# ---------------------------------------------------------------------------------------------------- earlier recordings
def read_history(path: Path) -> list[dict]:
    """The entries of the file, none if it does not exist. OSError or ValueError if it cannot be read or makes no sense."""
    try:
        history = json.loads(path.read_bytes())
    except FileNotFoundError:
        return []
    try:
        if history["format"] != FORMAT:
            raise ValueError(f"unknown format {history['format']!r}")
        return [entry | {"covered": from_json(entry["covered"])} for entry in history["entries"]]
    except (KeyError, TypeError) as e:
        raise ValueError(f"not a history of recordings: {e!r}") from e


def earlier(path: Path) -> list[Interval]:
    """The time covered by earlier recordings. A missing or damaged file is the same as an empty one."""
    try:
        return union(x for entry in read_history(path) for x in entry["covered"])
    except (OSError, ValueError):
        return []


def add_history(path: Path, label: str, note: str, covered: list[Interval]) -> None:
    entries = [entry for entry in read_history(path) if entry.get("label") != label]
    write_json(path, {"format": FORMAT, "entries": [*entries, {"label": label, "note": note, "covered": covered}]})


def main() -> None:
    parser = argparse.ArgumentParser(description="Count the time of earlier recordings in the total shown by the window.")
    commands = parser.add_subparsers(dest="command", required=True)
    add = commands.add_parser("import", help="add the time covered by another data folder of this program")
    add.add_argument("folder", type=Path, help="the folder that contains binance_futures (or depth, in version 1)")
    add.add_argument("--label", help="name of the entry (default: the path); an entry with the same name is replaced")
    add.add_argument("--note", default="", help="anything worth remembering about it")
    args = parser.parse_args()
    folder = args.folder.resolve()
    covered = Recording(folder).scan()
    if not covered:
        parser.exit(1, f"No order-book recordings of Binance futures in {folder}\n")
    try:
        add_history(HISTORY, args.label or str(folder), args.note, covered)
    except (OSError, ValueError) as e:      # do not replace what cannot be read: it may be worth repairing
        parser.exit(1, f"Cannot update {HISTORY}: {e}\n")
    print(f"Added {minutes(covered) / 60:.1f} h. All earlier recordings together: {minutes(earlier(HISTORY)) / 60:.1f} h")


if __name__ == "__main__":
    main()

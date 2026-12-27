"""Everything that touches the data folder: Parquet segments, liquidation and instrument CSV files."""
import json
import os
import shutil
import time
from collections import Counter, defaultdict
from collections.abc import Callable
from datetime import datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .config import FORMAT_FILE, FUTURES, LIQ_BACKLOG_MAX, UNSAVED_MAX
from .tables import (
    DICTIONARY_COLUMNS,
    ENCODINGS,
    INT64_LIST,
    LIQ_COLUMNS,
    LIQ_HEADERS,
    SCHEMAS,
    TABLES,
    events_table,
    source_of,
)

LiqRow = tuple[str, str, str]           # (source, date, CSV line)


class Writer:
    """Lives in a single writer thread. report(kind, detail, sym, src) and broken(src, sym, reason) carry news to the main thread."""

    def __init__(self, data: Path, report: Callable, broken: Callable):
        self.data, self.report, self.broken = data, report, broken
        self.parts = {k: [] for k in SCHEMAS}       # the current minute: (pair, table)
        self.ready = []                             # closed minutes not on disk yet: (kind, microseconds for the name, table)
        self.keep = {}                              # (kind, pair) -> digits after the point: changed only if necessary
        self.failed = set()                         # sources whose files cannot be written right now
        self.files = Counter()                      # kind -> files written (liquidations: appends)
        self.day_bytes = defaultdict(int)
        self.total = 0                              # bytes in the data folder; written: those of this run
        self.written = 0
        self.liq: list[LiqRow] = []                 # not on disk yet
        self.liq_since = {}                         # source -> since when its liquidations file has been busy
        self.liq_waiting = set()                    # sources with rows held in memory because of that
        self.liq_day = defaultdict(int)             # (source, date) -> liquidation rows

    def scan(self) -> None:
        """At the start: set unfinished files of the previous run aside and count the occupied space."""
        todo = [(self.data, "")]
        while todo:
            folder, day = todo.pop()
            for e in os.scandir(folder):
                if e.is_dir():
                    todo.append((e.path, e.name if e.name[4:5] == "-" else day))
                    continue
                if e.name.endswith((".parquet.part", ".csv.part")):
                    os.replace(e.path, e.path + ".orphan")
                size = e.stat().st_size
                self.total += size
                self.day_bytes[day or e.name[:10]] += size      # liquidations have no folder per day: <date>.csv
        for src in LIQ_COLUMNS:
            names = sorted(p.name for p in (self.data / src / "liquidations").glob("*.csv"))
            for name in names:                      # carry on counting the last day
                if name[:10] == names[-1][:10]:
                    self.liq_day[src, name[:10]] += max(0, (self.data / src / "liquidations" / name).read_bytes().count(b"\n") - 1)

    def copy_format(self) -> None:
        """The description of the format lies next to the data and travels with it."""
        target = self.data / FORMAT_FILE.name
        if FORMAT_FILE.exists() and not (target.exists() and target.read_bytes() == FORMAT_FILE.read_bytes()):
            shutil.copyfile(FORMAT_FILE, target)

    def _added(self, day: str, size: int) -> None:
        self.day_bytes[day] += size
        self.total += size
        self.written += size

    # ---------------------------------------------------------------- Parquet segments
    def add(self, buf: dict[str, list], seg_us: int | None = None) -> None:
        """Rows -> tables; with seg_us (when the minute began) the minute is over and goes to a file.
        A bad row or pair must not get in the way of the others, and the minute has to close whatever the data."""
        for kind, rows in buf.items():
            by = defaultdict(list)
            for sym, *row in [("", *row) for row in rows] if kind == "events" else rows:
                by[sym].append(tuple(row))
            for sym, rows in by.items():
                try:
                    self._convert(kind, sym, rows)
                except Exception as e:
                    src = source_of(kind)
                    self.report("DROPPED", f"{kind}: {len(rows)} rows lost, internal error: {e!r}", sym or None, src)
                    if kind.endswith(("/depth", "/snap")):
                        self.broken(src, sym, "dropped")
        if seg_us is not None:
            for kind, parts in self.parts.items():
                if parts:                           # pair after pair, the order within a pair is preserved
                    try:
                        table = pa.concat_tables([t for _, t in sorted(parts, key=lambda x: x[0])])
                    except Exception as e:          # stays until the next minute
                        self.report("WRITE_ERROR", f"{kind}: cannot assemble the minute, retrying: {e!r}", None, source_of(kind))
                        continue
                    self.ready.append((kind, seg_us, table))
                    self.parts[kind] = []
        self.save_ready()

    def _convert(self, kind: str, sym: str, rows: list[tuple]) -> None:
        keep, name = self.keep.get((kind, sym), (0, 0)), kind.split("/")[-1]
        try:
            table, self.keep[kind, sym] = TABLES[name](kind, sym, rows, keep)
            self.parts[kind].append((sym, table))
        except Exception as e:
            if len(rows) > 1:                       # not together, then every row with its own count of digits
                for row in rows:
                    self._convert(kind, sym, [row])
                return
            if name == "events":                    # the event itself has an unusable number or text: put it all into the text
                at, src, sym, what, *rest = rows[0]
                safe = at, src, None, what, f"stored as text ({type(e).__name__}): {(sym, *rest)!a}"[:2000], None, None, None
                self.parts[kind].append(("", events_table(kind, "", [safe], None)[0]))
                return
            raw = json.dumps(rows[0][-1] if name in ("depth", "snap") else rows[0], ensure_ascii=False)
            self.report("RAW_" + name.upper(), f"{e!r}: {raw}", sym, source_of(kind))   # the exchange's row goes to events whole
            if name == "depth":
                self.broken(source_of(kind), sym, "overflow")

    def save_ready(self) -> None:
        """Write the finished minutes. If one source fails only that source waits, and if the disk is not to blame, only that file."""
        waiting, failed, stuck = [], set(), set()
        for item in self.ready:
            src = source_of(item[0])
            try:
                if src not in stuck:
                    self._save(*item)
                    continue
            except Exception as e:
                failed.add(src)
                if isinstance(e, OSError):
                    stuck.add(src)
                if src not in self.failed:
                    self.report("WRITE_ERROR", f"cannot write to disk, retrying: {e!r}", None, src)
            waiting.append(item)
        self.ready, self.failed = waiting, failed
        for src in failed:
            while sum(t.nbytes for k, _, t in self.ready if source_of(k) == src) > UNSAVED_MAX[src]:
                i = next(i for i, x in enumerate(self.ready) if source_of(x[0]) == src)
                kind, _, table = self.ready.pop(i)
                self.report("DROPPED", f"{kind}: {table.num_rows} rows lost, the disk does not accept data", None, src)
                if kind.endswith(("/depth", "/snap")):      # the chain on disk is broken or left without a snapshot: get a new one
                    for sym in table["sym"].unique().to_pylist():
                        self.broken(src, sym, "dropped")

    def _save(self, kind: str, us: int, table: pa.Table) -> None:
        while True:
            t = datetime(1970, 1, 1) + timedelta(microseconds=us)
            path = self.data / kind / f"{t:%Y-%m-%d}" / f"{t:%H}" / f"seg_{t:%Y%m%dT%H%M%S%f}.parquet"
            if not path.exists():                   # finished files are never overwritten
                break
            us += 1
        path.parent.mkdir(parents=True, exist_ok=True)
        part = str(path) + ".part"
        names = {f"{f.name}.list.element" if f.type == INT64_LIST else f.name for f in table.schema}
        pq.write_table(table, part, compression="zstd", compression_level=9, row_group_size=4000,
                       use_dictionary=[c for c in DICTIONARY_COLUMNS if c in names],
                       column_encoding={c: e for c, e in ENCODINGS.items() if c in names})
        with open(part, "rb+") as f:
            os.fsync(f.fileno())
            size = f.seek(0, 2)                     # before the rename: after it nothing may fail, or the minute is written twice
        os.replace(part, path)
        self.files[kind] += 1
        self._added(f"{t:%Y-%m-%d}", size)

    # ---------------------------------------------------------------- instruments
    def save_ref(self, src: str, us: int, text: str) -> None:
        """The instrument list: a file of its own every time, the old ones stay."""
        while True:
            t = datetime(1970, 1, 1) + timedelta(microseconds=us)
            path = self.data / src / "instruments" / f"{t:%Y-%m-%dT%H%M%S}.csv"
            if not path.exists():
                break
            us += 1_000_000
        path.parent.mkdir(parents=True, exist_ok=True)
        part, data = str(path) + ".part", text.encode(errors="backslashreplace")
        with open(part, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(part, path)
        self._added(f"{t:%Y-%m-%d}", len(data))

    # ---------------------------------------------------------------- liquidations
    def add_liq(self, rows: list[LiqRow], final: bool = False) -> None:
        """Append rows. If the file is busy (open in Excel), wait; after 30 s or at the stop write to <date>_2.csv next to it."""
        self.liq += rows
        busy = set()
        for src, day in sorted({x[:2] for x in self.liq}):
            text = "".join(line for *key, line in self.liq if key == [src, day])
            for n in range(1, 10):
                path = self.data / src / "liquidations" / (f"{day}.csv" if n == 1 else f"{day}_{n}.csv")
                try:
                    if not self._append(src, path, day, text):
                        continue                    # a file of the earlier format with other columns: leave it alone
                    self.liq = [x for x in self.liq if x[:2] != (src, day)]
                    break
                except Exception as e:              # only this source waits
                    busy.add(src)
                    if src not in self.liq_since:
                        self.liq_since[src] = time.monotonic()
                        self.report("LIQ_BUSY" if isinstance(e, OSError) else "WRITE_ERROR",
                                    f"cannot open the liquidations file for writing, rows wait in memory: {e!r}", None, src)
                    if not final and time.monotonic() - self.liq_since[src] < 30:
                        break
        for src in set(self.liq_since) - busy:
            del self.liq_since[src]
        # liq_since outlives a successful write to <date>_2.csv, so that the next rows go there at once instead of waiting
        # 30 s again; whether anything is actually stuck in memory is a separate question
        self.liq_waiting = busy & {src for src, *_ in self.liq}
        for src in busy - {FUTURES}:
            mine = [x for x in self.liq if x[0] == src]
            if len(mine) > LIQ_BACKLOG_MAX:
                self.liq = [x for x in self.liq if x[0] != src] + mine[-LIQ_BACKLOG_MAX:]
                self.report("DROPPED", f"liquidations: {len(mine) - LIQ_BACKLOG_MAX} rows lost, the disk does not accept data", None, src)

    def _append(self, src: str, path: Path, day: str, text: str) -> bool:
        path.parent.mkdir(parents=True, exist_ok=True)
        header = LIQ_HEADERS[src].encode()
        with open(path, "ab+") as f:
            f.seek(0)
            first = f.readline()
            if first.endswith(b"\n") and first != header:
                return False
            size = f.seek(0, 2)
            if size:
                f.seek(size - 1)
                if f.read(1) != b"\n":              # after a power cut: the last line is torn
                    f.seek(max(0, size - 65536))
                    tail = f.read()
                    torn = tail[tail.rstrip(b"\0").rfind(b"\n") + 1:]
                    size -= len(torn)
                    f.truncate(size)
                    self.report("LIQ_TORN_LINE", f"{path.name}: removed a torn line {torn[:300]!r}", None, src)
            data = (b"" if size else header) + text.encode(errors="backslashreplace")
            try:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            except OSError:
                f.truncate(size)
                raise
        self.files[f"{src}/liquidations"] += 1
        self._added(day, len(data))
        self.liq_day[src, day] += text.count("\n")
        return True

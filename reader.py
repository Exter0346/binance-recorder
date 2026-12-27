"""Loader for the recorded market data: order books, snapshots, open interest, mark prices and liquidations.

Reads the files written by the recorder and rebuilds the order book of a pair at any recorded moment.

    import reader

    a, b = "2026-12-27 14:00", "2026-12-27 15:00"
    for t, book in reader.replay("binance_futures", "BTCUSDT", reader.every(a, b, 1000)):
        if book:                                    # None: the book is unknown at this moment (a gap in the recording)
            bids, asks = book.top(10)               # [(price, quantity), ...], best levels first
    oi = reader.load_oi("BTCUSDT", a, b, floats=True)
    mark = reader.load_mark("BTCUSDT", a, b, floats=True)
    liq = reader.load_liquidations(["binance_futures", "bybit_futures"], a, b, pair="BTCUSDT")

Source. The venue and market are always named explicitly, because BTCUSDT exists on several of them. SOURCES lists all
four: binance_futures, binance_spot, bybit_futures, okx_futures. Order books are recorded for BOOKS, liquidations for
LIQUIDATIONS; open interest and mark prices exist for Binance futures only.

Time. Everything is UTC. Arguments may be milliseconds since the epoch, strings such as "2026-12-27 14:00", datetime or
pandas.Timestamp; values without a time zone are taken as UTC. Both ends of a range are included.

Numbers. Prices and quantities are stored exactly, as integers: price = integer / 10**pdp, quantity = integer / 10**qdp.
pdp and qdp may differ between rows of the same pair. Conversion to floating point happens only on request and as the
last step: Book.top(), floats=True, to_float().

No data. The loaders return an empty table or frame with the usual columns; replay() yields None.

Recordings in the legacy layout (schema v1: no per-source folders, no signature inside the files) are read by the same
code as binance_futures. Every file and column is described in FORMAT.md.
"""
import csv
import numbers
import warnings
from collections.abc import Callable, Iterable, Iterator
from datetime import datetime
from itertools import pairwise
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

__all__ = ["BOOKS", "DATA", "LIQUIDATIONS", "SOURCES", "Book", "every", "load_depth", "load_events", "load_instruments",
           "load_liquidations", "load_mark", "load_oi", "load_snap", "ms", "origin", "replay", "to_float"]

DATA = Path(__file__).resolve().parent / "data"
BOOKS = ("binance_futures", "binance_spot")
LIQUIDATIONS = ("binance_futures", "bybit_futures", "okx_futures")
SOURCES = ("binance_futures", "binance_spot", "bybit_futures", "okx_futures")
MIN = 60_000
# A file is named after the start of its minute (legacy layout: the start or the end of a segment of up to 15 minutes),
# and late rows end up in one of the following files. So files are picked with a margin, and the exact selection is made
# by the timestamps in the rows themselves.
BEFORE, AFTER = 20 * MIN, 15 * MIN
SNAP_BACK = 40 * MIN        # how far before the first moment replay() looks for a snapshot (one is taken every 15 minutes)
LOOK_AHEAD = 60 * MIN       # how far past the last moment replay() looks for the change that proves the chain is unbroken

Time = int | float | numbers.Real | str | datetime     # everything ms() accepts; numpy numbers are numbers.Real

# Columns and types of the recorded tables: an empty result looks the same as a non-empty one.
_I, _I8, _F, _S, _L = pa.int64(), pa.int8(), pa.float64(), pa.string(), pa.list_(pa.field("element", pa.int64()))
_LEVELS = [("pdp", _I8), ("qdp", _I8), ("bp", _L), ("bq", _L), ("ap", _L), ("aq", _L)]
SCHEMAS = {name: pa.schema(fields) for name, fields in {
    "binance_futures/depth": [("sym", _S), ("E", _I), ("T", _I), ("U", _I), ("u", _I), ("pu", _I), ("recv_ms", _I), *_LEVELS],
    "binance_futures/snap": [("sym", _S), ("recv_ms", _I), ("E", _I), ("T", _I), ("lid", _I), ("reason", _S),
                             ("valid", pa.bool_()), *_LEVELS],
    "binance_futures/oi": [("sym", _S), ("T", _I), ("recv_ms", _I), ("qdp", _I8), ("oi", _I)],
    "binance_futures/mark": [("sym", _S), ("E", _I), ("recv_ms", _I), ("pdp", _I8), ("mark", _I), ("index", _I), ("fdp", _I8),
                             ("funding", _I), ("next_funding_ms", _I)],
    "binance_spot/depth": [("sym", _S), ("E", _I), ("U", _I), ("u", _I), ("recv_ms", _I), *_LEVELS],
    "binance_spot/snap": [("sym", _S), ("recv_ms", _I), ("lid", _I), ("reason", _S), ("valid", pa.bool_()), *_LEVELS],
    # the last three are integers on disk, but nearly always null, and pandas turns such columns into floats
    "events": [("ts_ms", _I), ("source", _S), ("sym", _S), ("kind", _S), ("detail", _S), ("prev_u", _F), ("pu", _F), ("u", _F)],
}.items()}
_DERIVED = ["derived_position", "derived_coin", "derived_qty", "derived_pair"]
LIQ_COLUMNS = {
    "binance_futures": ["exchange", "market", "time_utc", "symbol", "side", "price", "avg_price", "orig_qty", "last_filled_qty",
                        "filled_qty", "status", "order_type", "time_in_force", "ps", "st", *_DERIVED, "E", "T", "recv_ms"],
    "bybit_futures": ["exchange", "market", "time_utc", "symbol", "side", "qty", "bankruptcy_price", *_DERIVED, "E", "T", "recv_ms"],
    "okx_futures": ["exchange", "market", "time_utc", "symbol", "side", "posSide", "sz", "bkPx", "bkLoss", "ccy", "instType",
                    "instFamily", "uly", *_DERIVED, "T", "recv_ms"]}
REF_COLUMNS = ["exchange", "market", "saved_ms", "symbol", "status", "contract_type", "base", "quote", "settle", "tick_size",
               "lot_size", "min_qty", "contract_value", "contract_value_ccy", "contract_multiplier", "contract_kind", "listed_ms",
               "derived_coin", "derived_coins_per_unit", "derived_pair"]


def ms(t: Time) -> int:
    """Convert a UTC time to milliseconds since the epoch.

    Numbers, numpy scalars included, are taken as milliseconds already. Anything else goes through pandas.Timestamp;
    without a time zone it is UTC. A missing value (None, NaN, NaT, <NA>) raises ValueError."""
    if isinstance(t, numbers.Real):
        return int(t)
    t = pd.Timestamp(t)
    if t is pd.NaT:
        raise ValueError("the time is missing (None, NaT or <NA>)")
    return (t.tz_localize("UTC") if t.tz is None else t).value // 1_000_000


def every(t0: Time, t1: Time, step_ms: int) -> range:
    """Moments from t0 to t1 inclusive, step_ms milliseconds apart; meant for replay()."""
    return range(ms(t0), ms(t1) + 1, step_ms)


def to_float(x: Any, dp: Any) -> Any:
    """Convert exact integers to floating point: x / 10**dp. Works on numbers and on whole columns."""
    return x / 10.0 ** dp


def _check(source, allowed):
    if source not in allowed:
        raise ValueError(f"the first argument must be a source, one of {', '.join(allowed)}; got {source!r}")


def origin(path: str | Path) -> tuple[str, str, str, str]:
    """Tell where a Parquet file comes from: (exchange, market, kind, schema_version).

    The answer is taken from the signature inside the file, so it holds even if the file was moved. A file without a
    signature belongs to the legacy layout, that is, to Binance futures; its schema_version is "1"."""
    return _origin(pq.read_schema(path))


def _origin(schema):
    m = {k.decode(): v.decode() for k, v in (schema.metadata or {}).items()}
    if "exchange" in m:
        return m["exchange"], m["market"], m["kind"], m["schema_version"]
    # legacy layout: the kind is recognised by a column that only this kind has
    kind = next((k for k, c in (("snap", "lid"), ("depth", "bp"), ("oi", "oi"), ("events", "ts_ms")) if c in schema.names), "")
    return "binance", "futures", kind, "1"


def _same(path, got, source, kind):
    """Refuse a file from a foreign folder: otherwise data of one exchange would silently pass for another's."""
    if got != (source, kind):
        raise ValueError(f"{path} is in the wrong folder: it holds {got[0]} {got[1]}, expected {source} {kind}")


def _files(source, kind, t0, t1, data=DATA):
    """Files that may hold rows from [t0, t1] (ms), in time order."""
    folders = [Path(data, source, kind)] if source else [Path(data, kind)]
    if source == "binance_futures":
        folders.append(Path(data, kind))            # legacy layout: data/depth instead of data/binance_futures/depth
    out = {}                                        # a file present in both layouts is taken once
    for day in pd.date_range(pd.Timestamp(t0 - BEFORE, unit="ms").floor("D"), pd.Timestamp(t1 + AFTER, unit="ms"), freq="D"):
        for folder in folders:
            for f in (folder / f"{day:%Y-%m-%d}").glob("*/seg_*.parquet"):
                name = datetime.strptime(f.stem[4:], "%Y%m%dT%H%M%S%f" if len(f.stem) > 19 else "%Y%m%dT%H%M%S")
                if t0 - BEFORE <= ms(name) <= t1 + AFTER:
                    out.setdefault((f.name, f.stat().st_size), f)
    return sorted(out.values(), key=lambda f: f.name)


def _tables(source, kind, sym, t0, t1, data=DATA, time_col="E"):
    """Arrow tables, one per file: only the given pair and only rows with t0 <= time_col <= t1. Opens one file at a time."""
    for path in _files(source, kind, t0, t1, data):
        with pq.ParquetFile(path) as f:
            exchange, market, what, _ = _origin(f.schema_arrow)
            _same(path, (f"{exchange}_{market}", what), source, kind)
            groups = []                             # row groups that can hold the pair at all (a file is sorted by pair)
            for i in range(f.metadata.num_row_groups):
                s = f.metadata.row_group(i).column(0).statistics
                if s is None or not s.has_min_max or s.min <= sym <= s.max:
                    groups.append(i)
            if not groups:
                continue
            t = f.read_row_groups(groups)
        time = t[time_col]
        t = t.filter(pc.and_(pc.equal(t["sym"], sym), pc.and_(pc.greater_equal(time, t0), pc.less_equal(time, t1))))
        if t.num_rows:
            yield t.replace_schema_metadata(None)


def _load(source, kind, sym, t0, t1, data, time_col="E"):
    parts = list(_tables(source, kind, sym, ms(t0), ms(t1), data, time_col))
    t = pa.concat_tables(parts) if parts else SCHEMAS[f"{source}/{kind}"].empty_table()
    for i, name in enumerate(source.split("_")):
        t = t.add_column(i, ("exchange", "market")[i], pa.array([name] * len(t), pa.string()))
    return t


def load_depth(source: str, sym: str, t0: Time, t1: Time, data: str | Path = DATA) -> pa.Table:
    """Load every order book change of a pair, one row per exchange message.

    source      one of BOOKS
    sym         pair as the source names it: "1000PEPEUSDT" on futures is "PEPEUSDT" on spot
    t0, t1      range in UTC, both ends included; compared with E, the time the exchange sent the message
    data        folder with the recording

    Returns an Arrow table (.to_pandas() if needed) in recording order, which is the order of the exchange's update
    numbers. Numbers are exact integers scaled by pdp and qdp, times are milliseconds. A quantity is the new value of
    the level, 0 means the level is gone. No data: a table with the same columns and no rows."""
    _check(source, BOOKS)
    return _load(source, "depth", sym, t0, t1, data)


def load_snap(source: str, sym: str, t0: Time, t1: Time, data: str | Path = DATA) -> pa.Table:
    """Load order book snapshots of a pair.

    Arguments and result are those of load_depth(), but the range is compared with recv_ms, the time the snapshot was
    received: spot snapshots carry no exchange time. valid=True means that the snapshot fits into the recorded chain of
    changes, so a book can be built from it."""
    _check(source, BOOKS)
    return _load(source, "snap", sym, t0, t1, data, "recv_ms")


def load_oi(sym: str, t0: Time, t1: Time, floats: bool = False, data: str | Path = DATA) -> pd.DataFrame:
    """Load open interest of a Binance futures pair, in the base asset.

    t0, t1      range in UTC, both ends included; compared with recv_ms, the time of the measurement
    floats      False: oi is an exact integer, the value is oi / 10**qdp. True: oi is a float and qdp is dropped

    Columns: exchange, market, sym, T, recv_ms, qdp, oi. Times are milliseconds; T is when the value last changed on the
    exchange. No data: a frame with the same columns and no rows."""
    df = _load("binance_futures", "oi", sym, t0, t1, data, "recv_ms").to_pandas()
    return df.assign(oi=to_float(df["oi"], df["qdp"])).drop(columns="qdp") if floats else df


def load_mark(sym: str, t0: Time, t1: Time, floats: bool = False, data: str | Path = DATA) -> pd.DataFrame:
    """Load mark price, index price and funding rate of a Binance futures pair, one row per second.

    t0, t1      range in UTC, both ends included; compared with recv_ms, the time the message was received
    floats      False: exact integers, mark and index scaled by pdp, funding by fdp. True: floats, pdp and fdp are dropped

    Columns: exchange, market, sym, E, recv_ms, pdp, mark, index, fdp, funding, next_funding_ms. Times are milliseconds.
    No data: a frame with the same columns and no rows."""
    df = _load("binance_futures", "mark", sym, t0, t1, data, "recv_ms").to_pandas()
    if not floats:
        return df
    return df.assign(mark=to_float(df["mark"], df["pdp"]), index=to_float(df["index"], df["pdp"]),
                     funding=to_float(df["funding"], df["fdp"])).drop(columns=["pdp", "fdp"])


def _liq_file(path, raw):
    """Parse a liquidation file. A power failure can leave torn lines and runs of zero bytes in it: they are skipped with a warning."""
    *lines, tail = raw.split(b"\n")          # no newline at the end: the last line was not finished
    columns, rows, bad = lines[0].decode("utf-8-sig", "replace").rstrip("\r").split(",") if lines else [], [], int(bool(tail))
    times = sum(c in ("E", "T", "recv_ms") for c in columns)            # the last columns are timestamps
    for line in lines[1:]:
        text = line.rsplit(b"\0", 1)[-1].decode("utf-8", "replace").rstrip("\r")         # a whole line may follow the zeros
        row = next(csv.reader([text]), [])
        whole = len(row) == len(columns) and all(x.isdecimal() for x in row[-times:])
        if whole:
            rows.append(row)
        bad += b"\0" in line or not whole
    if bad:
        warnings.warn(f"{path.name}: {bad} damaged places, {len(rows)} intact rows read", stacklevel=3)
    return pd.DataFrame(rows, columns=columns, dtype=str)


def load_liquidations(sources: str | Iterable[str], t0: Time, t1: Time, pair: str | None = None, floats: bool = False,
                      data: str | Path = DATA) -> pd.DataFrame:
    """Load liquidations of one source or several; the exchange and market columns tell them apart.

    sources     one of LIQUIDATIONS or a list of them
    t0, t1      range in UTC, both ends included; compared with recv_ms, the time a row was received
    pair        only this Binance futures pair, e.g. "BTCUSDT"; other exchanges are matched by derived_pair
    floats      False: prices and quantities are the exchange's own strings. True: numbers, an empty value becomes NaN

    Returns a frame sorted by recv_ms, not by the time of the liquidation (T): OKX delivers some of them hours late.
    E, T and recv_ms are nullable integers in milliseconds; OKX has no E. With several sources the frame has the columns
    of all of them, NaN where a source lacks one. No data: a frame with the same columns and no rows.

    The meaning of side and the unit of quantity differ between exchanges (FORMAT.md). Only the derived_* columns are
    comparable, and they are not always filled:
      * an empty string means the value could not be determined unambiguously;
      * rows from legacy files (schema v1, Binance futures only) have no derived_* values at all. Read along with newer files
        they get NaN, and grouping by derived_position silently drops them unless dropna=False is passed; if only legacy
        files were read, the frame has no derived_* columns. Use side for these rows (Binance: SELL is a liquidated long,
        BUY a liquidated short)."""
    sources = [sources] if isinstance(sources, str) else list(sources)
    t0, t1, parts = ms(t0), ms(t1), []
    for source in sources:
        _check(source, LIQUIDATIONS)
        seen = set()                                # a copy of a file (e.g. one in each layout) is read once
        folders = [Path(data, source, "liquidations")] + [Path(data, "liquidations")] * (source == "binance_futures")
        # a file covers the day of receipt; a legacy one the day of sending, hence the previous day as well
        for day in pd.date_range(pd.Timestamp(t0 - AFTER, unit="ms").floor("D"), pd.Timestamp(t1, unit="ms"), freq="D"):
            for path in [p for folder in folders for p in sorted(folder.glob(f"{day:%Y-%m-%d}*.csv"))]:     # <date>_2.csv too
                raw = path.read_bytes()
                if raw in seen:
                    continue
                seen.add(raw)
                part = _liq_file(path, raw)
                if "recv_ms" not in part:           # the header itself is damaged
                    continue
                if "exchange" not in part:          # legacy file
                    part.insert(0, "exchange", "binance")
                    part.insert(1, "market", "futures")
                for got in (part["exchange"] + "_" + part["market"]).unique():
                    _same(path, (got, "liquidations"), source, "liquidations")
                if pair:
                    part = part[part["symbol" if source == "binance_futures" else "derived_pair"] == pair]
                parts.append(part)
    df = pd.concat(parts or [pd.DataFrame(columns=LIQ_COLUMNS[s], dtype=str) for s in sources or LIQUIDATIONS])
    for c in ("E", "T", "recv_ms"):                 # OKX has no E
        if c in df:
            df[c] = pd.to_numeric(df[c]).astype("Int64")
    df = df[(df["recv_ms"] >= t0) & (df["recv_ms"] <= t1)]
    if floats:
        for c in NUMBERS:
            if c in df:
                df[c] = pd.to_numeric(df[c].replace("", None))
        if df.empty:                                # an empty column gives to_numeric nothing to go by: it becomes int64
            df = df.astype({c: "float64" for c in NUMBERS if c in df})
    return df.sort_values("recv_ms", kind="stable").reset_index(drop=True)


NUMBERS = ("price", "avg_price", "orig_qty", "last_filled_qty", "filled_qty", "qty", "bankruptcy_price", "sz", "bkPx", "bkLoss", "derived_qty")


def load_events(t0: Time, t1: Time, data: str | Path = DATA) -> pd.DataFrame:
    """Load the recording log: starts, disconnects, gaps, clock checks. All sources at once, see the source column.

    t0, t1      range in UTC, both ends included; compared with ts_ms, the recorder's clock in milliseconds

    Columns: ts_ms, source, sym, kind, detail, prev_u, pu, u; the kinds are listed in FORMAT.md. No data: a frame with the
    same columns and no rows."""
    t0, t1 = ms(t0), ms(t1)
    parts = [pq.read_table(f).to_pandas() for f in _files("", "events", t0, t1, data)]
    df = pd.concat(parts or [SCHEMAS["events"].empty_table().to_pandas()], ignore_index=True)
    if "source" not in df:
        df["source"] = None
    df["source"] = df["source"].fillna("binance_futures")       # the legacy recorder knew no other source and wrote none
    return df[(df["ts_ms"] >= t0) & (df["ts_ms"] <= t1)].sort_values("ts_ms", kind="stable").reset_index(drop=True)


def load_instruments(source: str, t: Time, data: str | Path = DATA) -> pd.DataFrame:
    """Load the contract specifications of a source that were in force at moment t (UTC).

    That is the last file saved by then or, if there is none, the earliest one. source is one of SOURCES. One row per
    contract; every value is the exchange's own string, empty if the exchange does not report it. No data: a frame with
    the same columns and no rows."""
    _check(source, SOURCES)
    paths = sorted(Path(data, source, "instruments").glob("*.csv"))
    if not paths:
        return pd.DataFrame(columns=REF_COLUMNS, dtype=str)
    old = [p for p in paths if ms(datetime.strptime(p.stem, "%Y-%m-%dT%H%M%S")) <= ms(t)]
    path = old[-1] if old else paths[0]
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    for got in (df["exchange"] + "_" + df["market"]).unique():
        _same(path, (got, "instruments"), source, "instruments")
    return df


class Book:
    """Order book of one pair.

    bids, asks  {integer price: integer quantity}, exact; price = integer / 10**pdp, quantity = integer / 10**qdp
    lo, hi      integer prices between which every level is known. A snapshot has limited depth (1000 levels per side, 5000
                for BTC and ETH on spot); beyond it only levels that changed during the recording are visible
    E, u        exchange time (ms) and update number of the last applied change

    apply() and load() take a row as a dict of plain Python values, as Table.to_pylist() returns them."""

    def __init__(self):
        self.bids, self.asks = {}, {}
        self.pdp = self.qdp = 0
        self.lo = self.hi = None
        self.E = self.u = None

    def top(self, n: int = 20) -> tuple[list[tuple[float, float]], list[tuple[float, float]]]:
        """Best n levels as floats: (bids, asks), each a list of (price, quantity), best first."""
        p, q = 10 ** self.pdp, 10 ** self.qdp
        return ([(x / p, self.bids[x] / q) for x in sorted(self.bids, reverse=True)[:n]],
                [(x / p, self.asks[x] / q) for x in sorted(self.asks)[:n]])

    def _rows(self, row):
        """Levels of a row in the scale of the book; if the row has more decimals, the book is rescaled to match it."""
        dp, dq = row["pdp"] - self.pdp, row["qdp"] - self.qdp
        if dp > 0 or dq > 0:
            mp, mq = 10 ** max(dp, 0), 10 ** max(dq, 0)
            self.bids = {p * mp: q * mq for p, q in self.bids.items()}
            self.asks = {p * mp: q * mq for p, q in self.asks.items()}
            if self.lo is not None:
                self.lo, self.hi = self.lo * mp, self.hi * mp
            self.pdp, self.qdp = max(self.pdp, row["pdp"]), max(self.qdp, row["qdp"])
        mp, mq = 10 ** (self.pdp - row["pdp"]), 10 ** (self.qdp - row["qdp"])
        return [[(p * mp, q * mq) for p, q in zip(row[a], row[b])] for a, b in (("bp", "bq"), ("ap", "aq"))]

    def apply(self, row: dict) -> None:
        """Apply one change (a row of load_depth)."""
        bids, asks = self._rows(row)                # goes first: rescaling replaces the dictionaries of the book
        for side, levels in ((self.bids, bids), (self.asks, asks)):
            for p, q in levels:
                if q:
                    side[p] = q
                else:
                    side.pop(p, None)
        self.E, self.u = row["E"], row["u"]

    def load(self, snap: dict) -> None:
        """Apply a snapshot (a row of load_snap): inside its price range the book is replaced, deeper levels known from
        earlier changes are kept."""
        bids, asks = self._rows(snap)
        # a side missing from the snapshot altogether has no levels at any depth
        lo, hi = min((p for p, _ in bids), default=0), max((p for p, _ in asks), default=float("inf"))
        self.bids = {p: q for p, q in self.bids.items() if p < lo} | dict(bids)
        self.asks = {p: q for p, q in self.asks.items() if p > hi} | dict(asks)
        if self.lo is None or lo > self.hi or hi < self.lo:
            self.lo, self.hi = lo, hi
        else:
            self.lo, self.hi = min(lo, self.lo), max(hi, self.hi)


def _dicts(parts):
    """Rows of the tables as dicts. Same as to_pylist(), but several times faster for the lists of levels."""
    for t in parts:
        cols = []
        for c in t.columns:
            c = c.combine_chunks()
            if pa.types.is_list(c.type):
                off, values = c.offsets.to_pylist(), c.values.to_numpy().tolist()
                cols.append([values[a:b] for a, b in pairwise(off)])
            else:
                cols.append(c.to_pylist())
        for row in zip(*cols):
            yield dict(zip(t.column_names, row))


def replay(source: str, sym: str, times: Iterable[Time], data: str | Path = DATA,
           on_snap: Callable[[dict, Book, dict], None] | None = None) -> Iterator[tuple[int, Book | None]]:
    """Rebuild the order book of a pair at each of the given moments.

    source      one of BOOKS
    sym         pair as the source names it
    times       moments in ascending order: every(), a list, a DataFrame column. Compared with E, the exchange's clock
    on_snap     on_snap(snapshot, book before it, change) is called for each snapshot inside a chain; it serves to check the
                recording against the exchange

    Yields (t, book) for every moment: t in milliseconds, book after all changes with E <= t. It is one and the same Book,
    updated in place, so take what you need from it before moving on. Files are read one at a time and memory use stays flat.

    None instead of a book means that the book is unknown. A book is returned only if the chain of changes is proven
    unbroken from a snapshot through t, and the proof is the first change after t: it must link to the last one before t.
    So None is what you get
      * inside a gap in the recording and after it, until the next valid snapshot;
      * before the first snapshot, which is searched for from 40 minutes before the first moment (SNAP_BACK);
      * after the last recorded change of the pair: nothing proves yet that no later change was missed. For the same reason
        the book is unknown if the pair stayed silent for over an hour after the last of the moments (LOOK_AHEAD).

    Chain rule on futures: the first change after a snapshot has pu <= lid <= u, then pu of each change equals u of the
    previous one. On spot there is no pu and U of each change equals u of the previous one + 1, so U - 1 acts as pu."""
    _check(source, BOOKS)
    spot = source == "binance_spot"
    times = [ms(t) for t in times]
    if not times:
        return
    t0, t1 = times[0] - SNAP_BACK, times[-1] + LOOK_AHEAD       # reading stops at the first change after the last moment
    snaps = _dicts(_tables(source, "snap", sym, t0, t1, data, "recv_ms"))
    snap = next(snaps, None)
    book, last_u, i = None, None, 0
    for row in _dicts(_tables(source, "depth", sym, t0, t1, data)):
        if spot:
            row["pu"] = row["U"] - 1
        whole = row["pu"] == last_u                 # the chain is unbroken: nothing happened between the previous change and this one
        while i < len(times) and times[i] < row["E"]:
            yield times[i], book if whole else None
            i += 1
        if i == len(times):
            return
        if not whole:
            book = None
        last_u = row["u"]
        while snap and snap["lid"] < row["pu"]:     # the snapshot is older than the start of the chain and does not fit
            snap = next(snaps, None)
        while snap and row["pu"] <= snap["lid"] <= row["u"]:        # each one is checked: a later snapshot may have a smaller number
            if book is None:
                book = Book()
            elif on_snap:
                on_snap(snap, book, row)
            book.load(snap)
            snap = next(snaps, None)
        if book:
            book.apply(row)
    for t in times[i:]:
        yield t, None

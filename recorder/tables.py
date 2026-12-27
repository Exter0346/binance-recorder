"""What the files look like (Parquet schemas, CSV columns) and exact conversion of exchange numbers into them.

FORMAT.md describes the same for whoever reads the data; the two must agree.
"""
import csv
import io
from collections.abc import Iterable, Sequence
from decimal import Decimal

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc

from .config import BYBIT, FUTURES, OKX, SPOT

INT64, INT8, STRING, INT64_LIST = pa.int64(), pa.int8(), pa.string(), pa.list_(pa.int64())
_LEVELS = [("pdp", INT8), ("qdp", INT8), ("bp", INT64_LIST), ("bq", INT64_LIST), ("ap", INT64_LIST), ("aq", INT64_LIST)]
SCHEMA_VERSION = "2"


# ------------------------------------------------------------------------------------------------ Parquet
def _schema(src: str, kind: str, fields: list) -> pa.Schema:
    exchange, market = src.split("_") if src else ("all", "all")        # events name their source in a column
    return pa.schema(fields, metadata=dict(exchange=exchange, market=market, kind=kind, schema_version=SCHEMA_VERSION))


SCHEMAS = {f"{src}/{kind}" if src else kind: _schema(src, kind, fields) for src, kind, fields in (
    (FUTURES, "depth", [("sym", STRING), ("E", INT64), ("T", INT64), ("U", INT64), ("u", INT64), ("pu", INT64), ("recv_ms", INT64)]
     + _LEVELS),
    (FUTURES, "snap", [("sym", STRING), ("recv_ms", INT64), ("E", INT64), ("T", INT64), ("lid", INT64), ("reason", STRING),
                       ("valid", pa.bool_())] + _LEVELS),
    (FUTURES, "oi", [("sym", STRING), ("T", INT64), ("recv_ms", INT64), ("qdp", INT8), ("oi", INT64)]),
    (FUTURES, "mark", [("sym", STRING), ("E", INT64), ("recv_ms", INT64), ("pdp", INT8), ("mark", INT64), ("index", INT64),
                       ("fdp", INT8), ("funding", INT64), ("next_funding_ms", INT64)]),
    ("", "events", [("ts_ms", INT64), ("source", STRING), ("sym", STRING), ("kind", STRING), ("detail", STRING), ("prev_u", INT64),
                    ("pu", INT64), ("u", INT64)]),
    (SPOT, "depth", [("sym", STRING), ("E", INT64), ("U", INT64), ("u", INT64), ("recv_ms", INT64)] + _LEVELS),
    (SPOT, "snap", [("sym", STRING), ("recv_ms", INT64), ("lid", INT64), ("reason", STRING), ("valid", pa.bool_())] + _LEVELS))}
DICTIONARY_COLUMNS = ["sym", "source", "reason", "kind", "pdp", "qdp", "fdp"]
ENCODINGS = {c: "DELTA_BINARY_PACKED" for c in ("E", "T", "U", "u", "pu", "recv_ms", "ts_ms", "lid", "mark", "index", "next_funding_ms")}
ENCODINGS.update({f"{c}.list.element": "BYTE_STREAM_SPLIT" for c in ("bp", "bq", "ap", "aq")})


def source_of(kind: str) -> str:
    """"binance_spot/depth" -> "binance_spot"; the common journal, events, belongs to the main source."""
    return kind.split("/")[0] if "/" in kind else FUTURES


# ------------------------------------------------------------------------------------------------ CSV
# Liquidations: (column of the file, field of the exchange). Values are as the exchange sent them; derived_* are computed here
LIQ_COLUMNS = {
    FUTURES: [("symbol", "s"), ("side", "S"), ("price", "p"), ("avg_price", "ap"), ("orig_qty", "q"), ("last_filled_qty", "l"),
              ("filled_qty", "z"), ("status", "X"), ("order_type", "o"), ("time_in_force", "f"), ("ps", "ps"), ("st", "st")],
    BYBIT: [("symbol", "s"), ("side", "S"), ("qty", "v"), ("bankruptcy_price", "p")],
    OKX: [("symbol", "instId"), ("side", "side"), ("posSide", "posSide"), ("sz", "sz"), ("bkPx", "bkPx"), ("bkLoss", "bkLoss"),
          ("ccy", "ccy"), ("instType", "instType"), ("instFamily", "instFamily"), ("uly", "uly")]}
# T: time of the liquidation, E: of sending (ts at Bybit). OKX sends only the former and calls it ts
LIQ_TIMES = {FUTURES: ["E", "T"], BYBIT: ["E", "T"], OKX: ["T"]}
DERIVED = ["derived_position", "derived_coin", "derived_qty", "derived_pair"]
REF_COLUMNS = ["symbol", "status", "contract_type", "base", "quote", "settle", "tick_size", "lot_size", "min_qty", "contract_value",
               "contract_value_ccy", "contract_multiplier", "contract_kind", "listed_ms"]


def csv_line(values: Iterable) -> str:
    """A CSV line; None is empty. A line break inside a value is not allowed: the file is read line by line."""
    values = ["" if v is None else str(v) for v in values]
    if any("\n" in v or "\r" in v for v in values):
        raise ValueError("line break inside a value")
    out = io.StringIO()
    csv.writer(out, lineterminator="\n").writerow(values)
    return out.getvalue()


LIQ_HEADERS = {src: csv_line(["exchange", "market", "time_utc", *(c for c, _ in cols), *DERIVED, *LIQ_TIMES[src], "recv_ms"])
               for src, cols in LIQ_COLUMNS.items()}
REF_HEADER = csv_line(["exchange", "market", "saved_ms", *REF_COLUMNS, "derived_coin", "derived_coins_per_unit", "derived_pair"])


# ------------------------------------------------------------------------------------------------ exact numbers
def scale(strs: Sequence[str], keep: int = 0) -> tuple[int, np.ndarray]:
    """Number strings of the exchange -> (dp, int64 integers), value = integer / 10**dp. No float, no rounding.
    dp is the smallest that makes all of them integers, but not below keep if possible. OverflowError if int64 is too small."""
    if not strs:
        return keep, np.zeros(0, np.int64)
    try:                                # the usual case: all numbers have the same count of digits after the point
        a = pa.array(strs, STRING)
        dot = pc.find_substring(a, ".")
        d = pc.min_max(pc.if_else(pc.equal(dot, -1), 0, pc.subtract(pc.subtract(pc.binary_length(a), dot), 1))).as_py()
        if d["min"] == d["max"]:
            x = pc.cast(pc.replace_substring(a, ".", "", max_replacements=1), INT64).to_numpy()
            dp = d["max"]
            while dp > keep and not (x % 10).any():
                x, dp = x // 10, dp - 1
            return dp, x
    except pa.ArrowInvalid:
        pass
    parts = []
    for s in strs:                      # different counts of digits, exponents, very long numbers
        i, _, f = format(Decimal(s), "f").partition(".")
        parts.append((i, f.rstrip("0")))
    dp = max(len(f) for _, f in parts)
    x = [int(i + f.ljust(dp, "0")) for i, f in parts]
    if dp > 100 or max(map(abs, x)) >= 2 ** 63:
        raise OverflowError("number does not fit into int64")
    return dp, np.array(x, np.int64)


# ------------------------------------------------------------------------------------------------ rows -> tables
Keep = tuple[int, int]                  # (dp of prices, dp of quantities) of the previous table of the pair: changed only if necessary


def level_columns(books: Sequence[tuple], keep: Keep) -> tuple[dict, Keep]:
    """[(bids, asks)] as exchange strings -> columns pdp, qdp, bp, bq, ap, aq and the new (pdp, qdp)."""
    p, q, ob, oa = [], [], [0], [0]     # prices, quantities, offsets of bids and asks: first all bids, then all asks
    for side, off in ((0, ob), (1, oa)):
        first = len(p)
        for book in books:
            for level in book[side]:
                p.append(level[0])
                q.append(level[1])
            off.append(len(p) - first)
    pdp, p = scale(p, keep[0])
    qdp, q = scale(q, keep[1])
    n, nb = len(books), ob[-1]
    ob, oa = pa.array(ob, pa.int32()), pa.array(oa, pa.int32())
    lists = pa.ListArray.from_arrays
    return dict(pdp=pa.array(np.full(n, pdp, np.int8)), qdp=pa.array(np.full(n, qdp, np.int8)),
                bp=lists(ob, pa.array(p[:nb])), bq=lists(ob, pa.array(q[:nb])),
                ap=lists(oa, pa.array(p[nb:])), aq=lists(oa, pa.array(q[nb:]))), (pdp, qdp)


def depth_table(kind: str, sym: str, rows: list, keep: Keep) -> tuple[pa.Table, Keep]:
    cols, keep = level_columns([(d["b"], d["a"]) for _, d in rows], keep)
    schema = SCHEMAS[kind]
    cols.update({k: pa.array([d[k] for _, d in rows], INT64) for k in ("E", "T", "U", "u", "pu") if k in schema.names},
                sym=pa.array([sym] * len(rows)), recv_ms=pa.array([recv_ms for recv_ms, _ in rows], INT64))
    return pa.table(cols, schema=schema), keep


def snap_table(kind: str, sym: str, rows: list, keep: Keep) -> tuple[pa.Table, Keep]:
    cols, keep = level_columns([(s["bids"], s["asks"]) for *_, s in rows], keep)
    recv, reason, valid, snaps = zip(*rows)
    cols.update(sym=pa.array([sym] * len(rows)), recv_ms=pa.array(recv, INT64), reason=pa.array(reason), valid=pa.array(valid),
                lid=pa.array([s["lastUpdateId"] for s in snaps], INT64))
    schema = SCHEMAS[kind]
    cols.update({k: pa.array([s[k] for s in snaps], INT64) for k in ("E", "T") if k in schema.names})      # spot has none
    return pa.table(cols, schema=schema), keep


def oi_table(kind: str, sym: str, rows: list, keep: Keep) -> tuple[pa.Table, Keep]:
    t, recv, value = zip(*rows)
    dp, x = scale(value, keep[1])
    return pa.table(dict(sym=pa.array([sym] * len(rows)), T=pa.array(t, INT64), recv_ms=pa.array(recv, INT64),
                         qdp=pa.array(np.full(len(rows), dp, np.int8)), oi=pa.array(x)), schema=SCHEMAS[kind]), (0, dp)


def mark_table(kind: str, sym: str, rows: list, keep: Keep) -> tuple[pa.Table, Keep]:
    recv, E, mark, index, funding, following = zip(*rows)
    n = len(rows)
    pdp, x = scale(mark + index, keep[0])
    fdp, f = scale([v or "0" for v in funding], keep[1])
    return pa.table(dict(sym=pa.array([sym] * n), E=pa.array(E, INT64), recv_ms=pa.array(recv, INT64),
                         pdp=pa.array(np.full(n, pdp, np.int8)), mark=pa.array(x[:n]), index=pa.array(x[n:]),
                         fdp=pa.array(np.full(n, fdp, np.int8)),
                         funding=pa.array(f, mask=np.array([not v for v in funding])),      # an empty rate is null, not zero
                         next_funding_ms=pa.array(following, INT64)), schema=SCHEMAS[kind]), (pdp, fdp)


def events_table(kind: str, sym: str, rows: list, keep: Keep | None) -> tuple[pa.Table, Keep | None]:
    schema = SCHEMAS[kind]
    return pa.Table.from_arrays([pa.array(c, f.type) for c, f in zip(zip(*rows), schema)], schema=schema), keep


TABLES = {"depth": depth_table, "snap": snap_table, "oi": oi_table, "mark": mark_table, "events": events_table}

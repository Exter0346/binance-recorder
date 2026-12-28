# Market data recording format

This document specifies the files that the `recorder` package writes to disk: directory layout, Parquet and CSV schemas, units,
timestamps, order-book chaining rules, the event journal, and the known limitations of each exchange feed. It is meant for
someone opening the files for the first time, and is sufficient to parse them without the code. Schema version: 2. The files
are read with `reader.py`, which sits next to the program. A copy of this document is placed in the `data` folder.

Not affiliated with Binance, Bybit or OKX.

Reading is supported on Python 3.11–3.13 (tested with 3.11) and requires pandas 2.x or 3.x (tested with 3.0.5) and pyarrow 16 or
later (tested with 21.0): integer columns use the `BYTE_STREAM_SPLIT` encoding, which older pyarrow versions cannot decode.

**The essentials**

1. **Never guess the source.** `BTCUSDT` exists on Binance futures, on Binance spot and on Bybit; these are different markets
   with different prices. The source is recorded three times: in the path, inside the file (Parquet metadata or CSV columns)
   and in the argument passed to `reader.py`.
2. **For model training, treat `recv_ms`, not the exchange time, as the moment a value became known.** Otherwise the model
   looks into the future: a Binance liquidation arrives about a second after it happened, and some OKX liquidations arrive
   11 hours late. See [§4](#4-time).
3. **Numbers are exact integers, and every row carries its own scale**: price = integer / 10^`pdp`, quantity = integer / 10^`qdp`.
4. **Each exchange has its own meaning of side and its own quantity unit for liquidations.** Only the `derived_*` columns
   mean the same thing everywhere.
5. **Gaps in the recording are not filled; they are marked.** `reader.replay` yields `None` wherever the book is unknown.

## Contents

1. [Sources](#1-sources)
2. [Folders](#2-folders)
3. [Numbers](#3-numbers)
4. [Time](#4-time)
5. [Order book](#5-order-book-binance_futuresdepth-binance_spotdepth)
6. [Snapshots](#6-snapshots-binance_futuressnap-binance_spotsnap)
7. [Reconstructing the book](#7-reconstructing-the-book)
8. [Open interest](#8-open-interest-binance_futuresoi)
9. [Mark price](#9-mark-price-binance_futuresmark)
10. [Liquidations](#10-liquidations-sourceliquidationsdatecsv)
11. [Contract reference](#11-contract-reference-sourceinstrumentsdatettimecsv)
12. [Event journal](#12-event-journal-events)
13. [What the data does not contain](#13-what-the-data-does-not-contain)
14. [Version 1 recordings](#14-version-1-recordings)
15. [Examples](#15-examples)

---

## 1. Sources

| Folder | What it is | What is recorded | Endpoints | Coverage |
|---|---|---|---|---|
| `binance_futures` | Binance USDⓈ-M perpetuals | order books, snapshots, open interest, mark price, liquidations | `fstream.binance.com`, REST `fapi.binance.com` | the selected pairs (usually 80); liquidations cover the whole market |
| `binance_spot` | Binance spot | order books, snapshots | `data-stream.binance.vision`, REST `data-api.binance.vision` | those of the selected pairs that exist on spot (41 of 80 as of 2026-12-27) |
| `bybit_futures` | Bybit USDT perpetuals | liquidations | `stream.bybit.com/v5/public/linear` | all contracts (840) |
| `okx_futures` | OKX perpetuals (SWAP) | liquidations | `ws.okx.com/ws/v5/public` | all contracts, both USDT/USDC- and USD-margined (573) |

The primary source is `binance_futures`. The others are secondary: their failure does not stop the futures recording, so for
the same hour futures data may be present while, say, Bybit is missing. Trades and best quotes (bookTicker) are not recorded.

## 2. Folders

Dates and hours in names are UTC.

```
data\
  FORMAT.md                                       this file
  binance_futures\
    depth\2026-12-27\14\seg_20261227T140000012345.parquet    order-book updates
    snap\…                                                   order-book snapshots
    oi\…                                                     open interest
    mark\…                                                   mark price, index price, funding rate
    liquidations\2026-12-27.csv                              liquidations
    instruments\2026-12-27T140002.csv                        contract reference
  binance_spot\      depth\…  snap\…  instruments\…
  bybit_futures\     liquidations\…  instruments\…
  okx_futures\       liquidations\…  instruments\…
  events\2026-12-27\14\seg_….parquet              shared journal: starts, disconnects, gaps, clock checks
  _state\                                         internal: lock, status for the GUI. Not needed for processing
```

* `seg_YYYYMMDDTHHMMSS` plus 6 digits of microseconds is the start of the recorded minute. There is one file per minute with all
  pairs in it (sorted by `sym`, and in recording order within a pair; for order books that is the order of the exchange's
  update IDs). A row close to a minute boundary may land in the neighbouring file, and after a lagging connection has been
  replaced (`LAG`) in a file up to 10 minutes later: filter by the time columns, not by file name.
* A liquidation file covers the day on which rows **arrived** (`recv_ms`, UTC). There may be `<date>_2.csv`, `_3.csv` next to it:
  they are written while the main file is held by another program or has an older set of columns. Read them all together.
* `*.part` is a file being written right now; `*.part.orphan` is one left behind by an abnormal shutdown and renamed at the next
  start. Do not read either as regular data. An orphan is usually truncated, but after a power loss it can also be a complete
  file whose final rename did not reach the disk.
* Finished Parquet and `instruments` files are never rewritten, and the program never deletes recorded data.

**Signature inside Parquet** (schema metadata): `exchange`, `market`, `kind`, `schema_version`. It stays with the file when the
file is moved; `reader.origin(path)` shows it. For `events`, `exchange` and `market` are both `all`, and the source is in the
`source` column. In CSV files the first two columns are `exchange` and `market`. `reader.py` refuses to read a file that lies in
the folder of a different source or kind, and accepts a file without a signature only as a version 1 recording
(`binance_futures`). If a copy of the same file exists in both the old and the new layout, it is read once.

## 3. Numbers

Exchanges send numbers as strings; the program converts them to integers without floating-point arithmetic or rounding.

* `pdp` is the number of decimal places of the prices in the row, `qdp` of the quantities, `fdp` of the funding rate.
* Example: `pdp = 2`, price `4988942` → 49889.42. `qdp = 3`, quantity `1500` → 1.5.
* **The scale may differ between rows of the same pair.** Bring integers to a common scale before comparing them.
* In CSV files numbers are the exchange's text as is (`0.2220000`). Read them as strings if you need them exact.
* A row containing a number that does not fit into int64 is written in text form as a `RAW_*` event (see [§12](#12-event-journal-events)).

## 4. Time

All timestamps are Unix milliseconds, UTC.

| Column | Meaning | Whose clock |
|---|---|---|
| `E` | when the exchange sent the message | exchange |
| `T` | when the event happened (for open interest: when it last changed) | exchange |
| `recv_ms` | when the message (or REST response) arrived at the recording machine | recording clock |
| `ts_ms` (events), `saved_ms` (instruments) | when the event was recorded / the reference was received | recording clock |

**The recording clock** follows Binance Futures time: the offset is measured at start and every 10 minutes (`CONN_CLOCK_SYNC`),
and the Windows clock does not affect it. Its accuracy is no better than half the round trip to the exchange: up to ±130 ms
when measured from a residential connection in Europe. Exchange timestamps are never adjusted. The clocks of Bybit, OKX and
Binance spot are compared with the recording clock every 10 minutes (`CLOCK_OFFSET`, `offset_ms` = exchange clock minus
recording clock). To convert an exchange timestamp to the recording clock, subtract `offset_ms`. The smaller `rtt_ms` is in the
same row, the more accurate the measurement: at the usual 260–275 ms the offsets of all three were within ±7 ms, while with
occasional 350+ ms round trips the measurement is off by tens of milliseconds. Use the measurements with the lowest `rtt_ms`.

**Do not look into the future.** Time from the event to its arrival (measured on 2026-12-27 from a residential connection in
Europe):

| Data | Typical | Tail on a healthy connection |
|---|---|---|
| futures order book, `recv_ms − E` | 0.1–0.3 s | up to 1–3 s |
| spot order book, `recv_ms − E` | 0.13–0.20 s | up to 1.3 s |
| mark price, `recv_ms − E` | 0.2 s | up to 1.3 s |
| Binance liquidations, `recv_ms − T` | 1.1 s | 1.3 s |
| Bybit liquidations, `recv_ms − T` | 0.4 s | 0.6 s |
| OKX liquidations, `recv_ms − T` | 2–3 s, occasionally up to 50 s | **some rows arrive 11.3 hours late** |

When the connection is in trouble the tail is much longer, for every stream. Expect seconds around reconnects; during a network
stall, delays of up to about 2 minutes were observed on the futures order book. In that session, which included the stall, the
99th percentile was about 24 s and the maximum about 133 s. Never assume a fixed upper bound: `recv_ms` holds the actual arrival
time of every row.

A feature such as "there was a liquidation at 14:00:00" becomes available to a model only at `recv_ms`. The same applies to open
interest: it is known from `recv_ms`, not from `T`. Different sources should also be joined on `recv_ms`.
`reader.replay` builds the book by `E`; if the moment of knowledge matters, add the delay or take `recv_ms` from `load_depth`.

**`recv_ms` can go backwards in order-book data.** When a connection lags, a replacement is opened alongside it (event `LAG`), and
its fresh rows arrive before the old connection has delivered the earlier ones. Row order still follows the exchange's update
IDs, and each row keeps its own true `recv_ms`. The book after a given row is known only once that row and all rows before it have
arrived: use the running maximum of `recv_ms` per pair (`df["recv_ms"].cummax()`) without re-sorting the rows. While a connection
lags, its 10 pairs are behind all the others.

---

## 5. Order book: `binance_futures\depth`, `binance_spot\depth`

One row is one exchange message: what changed in the pair's book over roughly 100 ms. No changes, no row.

| Column | Type | Meaning | Exchange field |
|---|---|---|---|
| `sym` | string | pair (on spot, the spot name: `PEPEUSDT`, not `1000PEPEUSDT`) | `s` |
| `E` | int64 | send time, ms | `E` |
| `T` | int64 | transaction/update time, ms. **Futures only** | `T` |
| `U` | int64 | ID of the first update in the message | `U` |
| `u` | int64 | ID of the last update in the message | `u` |
| `pu` | int64 | `u` of the previous message for this pair. **Futures only** | `pu` |
| `recv_ms` | int64 | arrival time, ms | — |
| `pdp`, `qdp` | int8 | decimal places of prices and quantities | — |
| `bp`, `bq` | list\<int64\> | bid prices and new quantities | `b` |
| `ap`, `aq` | list\<int64\> | ask prices and new quantities | `a` |

The quantity is the **new value at the level**, not an increment; `0` means the level is gone. Quantities are in the pair's base
asset; for `1000PEPEUSDT` the unit is 1000 PEPE, and the price is per 1000 PEPE.

On spot, the same message received over different connections may have an `E` that differs by a few ms: each server sets its own.

## 6. Snapshots: `binance_futures\snap`, `binance_spot\snap`

The full book to a limited depth, from REST.

| Column | Type | Meaning |
|---|---|---|
| `sym` | string | pair |
| `recv_ms` | int64 | when the response arrived, ms |
| `E`, `T` | int64 | exchange time, ms. **Futures only**: spot snapshots carry no time |
| `lid` | int64 | `lastUpdateId`: the snapshot includes all updates with IDs up to this one |
| `reason` | string | why it was taken: `start`, `periodic`, `reconnect` (after a disconnect), `gap` (after missing updates), `resync` (the previous one did not line up), `overflow`, `dropped` |
| `valid` | bool | `true`: it falls inside an unbroken chain of recorded updates, so a book can be built from it |
| `pdp`, `qdp`, `bp`, `bq`, `ap`, `aq` | | same as in `depth`; best levels first |

| | Depth per side | Frequency |
|---|---|---|
| futures | 1000 levels | every 15 minutes; every 2 minutes if 1000 levels span less than 1% of the price (BTC, ETH and others) |
| spot | 1000 levels; 5000 for BTC and ETH | every 15 minutes; every 2 minutes for an equally narrow band |

The reason for the spot depths: 1000 levels cover only about ±0.5% of the price for BTC and ±1.2% for ETH, while 5000 cover about
±2.3% and ±7%; for the other pairs checked, even 1000 levels cover at least ±10%. (The narrower side is given; the other one may
reach slightly further.)

**The full book is known only within the snapshot band.** Beyond it, only levels that changed during the recording are visible.
For BTC futures, 1000 levels are only about ±0.25% of the price. In `reader.py` the band limits are `book.lo` and `book.hi`.

## 7. Reconstructing the book

`reader.replay` does this for you. If you write your own, these are the rules (rows of a pair in recording order):

**Futures**
1. Take a snapshot with `valid = true`.
2. Discard updates with `u < lid`.
3. The first update to apply is the one with `pu <= lid <= u`.
4. From then on, each update's `pu` must equal the previous update's `u`. If it does not, there is a gap: the book is unknown until
   the next valid snapshot.

**Spot** — there is no `pu` column; IDs are consecutive
1. Take a snapshot with `valid = true`.
2. Discard updates with `u <= lid`.
3. The first update to apply is the one with `U <= lid + 1 <= u`.
4. From then on, each update's `U` must equal the previous update's `u` **+ 1**. If it does not, there is a gap.

To apply an update, set the new quantity at each price, and remove the level when it is `0`. The spot rule does not work on futures
(or the other way round): on futures there are legitimate jumps between `u` and the next `U`.

**When the book counts as known.** The book at a moment is proven only by the pair's next recorded change: if that change links to
the chain, nothing was missed in between. `replay` looks for it up to 60 minutes past the last requested moment and yields `None` if
there is none, so every moment after the pair's last recorded row is `None`. A snapshot is searched for from 40 minutes before the
first requested moment.

## 8. Open interest: `binance_futures\oi`

| Column | Type | Meaning |
|---|---|---|
| `sym` | string | pair |
| `T` | int64 | when the value last changed on the exchange, ms |
| `recv_ms` | int64 | when it was sampled, ms |
| `qdp` | int8 | decimal places |
| `oi` | int64 | open interest in the base asset, integer / 10^`qdp` |

Each pair is sampled every 30 s (every 60 s with more than 100 pairs). A failed sample is skipped and never backfilled.

## 9. Mark price: `binance_futures\mark`

| Column | Type | Meaning | Exchange field |
|---|---|---|---|
| `sym` | string | pair | `s` |
| `E` | int64 | exchange time, ms | `E` |
| `recv_ms` | int64 | arrival time, ms | — |
| `pdp` | int8 | decimal places of `mark` and `index` | — |
| `mark` | int64 | mark price: what the exchange uses for PnL and liquidations | `p` |
| `index` | int64 | index price: average spot price across several exchanges | `i` |
| `fdp` | int8 | decimal places of the funding rate | — |
| `funding` | int64 | current funding rate, integer / 10^`fdp` (0.0001 = 0.01%); null if the exchange did not send one | `r` |
| `next_funding_ms` | int64 | time of the next funding settlement, ms | `T` |

One row per second. Until settlement the rate is a running estimate and keeps changing. The fields `ap` (smoothed mark price) and
`P` (estimated settlement price) are not stored.

---

## 10. Liquidations: `<source>\liquidations\<date>.csv`

UTF-8, comma-separated, header in the first line. Column order:
`exchange, market, time_utc, <exchange fields>, <derived_*>, <timestamps>, recv_ms`.

**Common columns**

| Column | Meaning |
|---|---|
| `exchange`, `market` | `binance` / `bybit` / `okx`, `futures` |
| `time_utc` | the first of the time columns in human-readable form |
| `derived_position` | **computed:** which position was liquidated, `long` or `short`; empty if it cannot be determined unambiguously |
| `derived_coin` | **computed:** the coin without a multiplier: `1000PEPEUSDT` → `PEPE` |
| `derived_qty` | **computed exactly:** quantity in that coin; empty if it cannot be determined |
| `derived_pair` | **computed:** the same pair on Binance futures; empty if there is none or the match is uncertain |
| `E`, `T`, `recv_ms` | see [§4](#4-time); OKX has no `E` column |

`derived_*` are the only columns that can be compared across exchanges. Everything else is verbatim from the exchange.
Mind the prices: `price`, `bankruptcy_price` and `bkPx` are per contract unit (for `1000PEPEUSDT`, per 1000 PEPE), while
`derived_qty` is in PEPE. Notional value = price × quantity **taken from the exchange's own columns**; for OKX, also ×
`derived_coins_per_unit` from the contract reference (for contracts without a multiplier in the name).

`derived_pair` is filled only when the coin, the settlement currency **and the price** (within 3%) all match: the same name can
denote different coins on different exchanges (this filtered out JD, ON, QNT and BB, for example). An empty value is not an error.

### Binance (`binance_futures`)

| Column | Field | Meaning |
|---|---|---|
| `symbol` | `s` | pair |
| `side` | `S` | side of the exchange's **order**: `SELL` means a **long** was liquidated, `BUY` a **short** |
| `price`, `avg_price` | `p`, `ap` | order price; average fill price |
| `orig_qty`, `last_filled_qty`, `filled_qty` | `q`, `l`, `z` | order quantity, last fill, total filled; in the pair's base asset. `derived_qty` is computed from `filled_qty` |
| `status`, `order_type`, `time_in_force` | `X`, `o`, `f` | order state and type (usually `FILLED`, `LIMIT`, `IOC`) |
| `ps`, `st` | `ps`, `st` | underlying pair (`BTCUSD` for `BTCUSD_PERP`); symbol type: `1` = USDⓈ-M, `2` = COIN-M |

**Completeness:** only the largest liquidation per pair per second. A sum over the file is a lower bound.

The same stream also carries COIN-M contracts (`BTCUSD_PERP`, `ETHUSD_PERP`; `st` = 2). Their quantities are **in contracts**, not
coins; they are absent from the contract reference, and their `derived_coin`, `derived_qty` and `derived_pair` are empty.

### Bybit (`bybit_futures`)

| Column | Field | Meaning |
|---|---|---|
| `symbol` | `s` | contract; names are almost the same as on Binance, but not always (`SHIB1000USDT`) |
| `side` | `S` | side of the **position**: `Buy` means a **long** was liquidated, `Sell` a **short**. **The opposite of Binance** |
| `qty` | `v` | executed quantity in the contract's base asset |
| `bankruptcy_price` | `p` | bankruptcy price of the position, **not** the fill price and not a market price |
| `E` | `ts` | message send time |
| `T` | `T` | liquidation time |

**Completeness:** the exchange states that it publishes all liquidations; messages come every 500 ms.

### OKX (`okx_futures`)

| Column | Field | Meaning |
|---|---|---|
| `symbol` | `instId` | contract: `BTC-USDT-SWAP` |
| `side` | `side` | side of the **order**: `sell` / `buy` |
| `posSide` | `posSide` | position side: `long`, `short` or `net` |
| `sz` | `sz` | quantity **in contracts**, not coins |
| `bkPx` | `bkPx` | bankruptcy price (price of the transaction with the exchange's liquidation account) |
| `bkLoss` | `bkLoss` | loss in excess of the margin |
| `ccy`, `instType`, `instFamily`, `uly` | | currency (usually empty), type (`SWAP`), family, underlying index |
| `T` | `ts` | liquidation time |

`derived_position` is filled only when `posSide` and `side` agree: `long` + `sell` or `short` + `buy`. For `net`, or when they
contradict each other, it is empty: the exchange documentation does not define this case unambiguously.

`derived_qty = sz × ctVal × ctMult × name multiplier`. Example: 1 contract of `BTC-USDT-SWAP` = 0.01 BTC, of `PEPE-USDT-SWAP` =
10,000,000 PEPE. USD-margined contracts (`BTC-USD-SWAP`) are sized in dollars and the number of coins depends on the price, so
`derived_qty` is empty.

**Completeness: the feed is incomplete.** The exchange itself states that these are not all of its liquidations and that time order
is not guaranteed. Some rows arrive about 11.3–11.4 hours late (21 of 108 in a sample; the rest within a minute). They are not
discarded and are stored in the file of the day on which they **arrived**; `T` shows when the liquidation happened. For
"in the moment" training, rows with `recv_ms − T` above one minute should usually be dropped.

**Duplicates.** An identical row received over two connections (during a planned replacement) is written once. Identical rows
received over a single connection are the exchange's own data and are kept.

## 11. Contract reference: `<source>\instruments\<date>T<time>.csv`

Saved at start, once per UTC day, and whenever something has changed (for spot, only at start and once a day). The file in effect at a
given moment is the last one saved before it. Values are the exchange's text; empty means the exchange does not provide the value.

| Column | Meaning |
|---|---|
| `exchange`, `market`, `saved_ms` | source and time received |
| `symbol`, `status`, `contract_type` | contract, state (`TRADING`, `Trading`, `live`, …), type, as given by the exchange |
| `base`, `quote`, `settle` | base asset, quote currency, settlement currency |
| `tick_size`, `lot_size`, `min_qty` | price step, quantity step, minimum quantity (in contracts for OKX) |
| `contract_value`, `contract_value_ccy`, `contract_multiplier`, `contract_kind` | contract size, its currency, multiplier, `linear` / `inverse` |
| `listed_ms` | start of trading, ms |
| `derived_coin`, `derived_coins_per_unit` | **computed:** the coin and how many of it one quantity unit holds (`1000PEPEUSDT` → `PEPE`, `1000`) |
| `derived_pair` | **computed:** the Binance futures pair |

`binance_futures` lists all USDⓈ-M contracts. `binance_spot` lists all USDT pairs, with `derived_pair` filled only for the recorded
ones. Spot ↔ futures: `PEPEUSDT` (spot) = `1000PEPEUSDT` (futures); the futures price is per 1000 coins.

## 12. Event journal: `events`

| Column | Type | Meaning |
|---|---|---|
| `ts_ms` | int64 | recording clock time, ms |
| `source` | string | source folder; events about the recording as a whole use `binance_futures` |
| `sym` | string | pair, if the event is about one |
| `kind` | string | event kind |
| `detail` | string | details |
| `prev_u`, `pu`, `u` | int64 | `GAP` only: ID of the last recorded update, then `pu` and `u` of the next one (on spot, `pu` = `U − 1`) |

| `kind` | What happened | Effect on the data |
|---|---|---|
| `START`, `STOP` | recording started (list of pairs) and ended (reason). No `STOP` means the program was cut off | no data before `START` or after `STOP` |
| `RESTART` | the recorder had died and its supervisor started it again; written before `START`. `detail`: the exit code of the run that died and when that was (PC clock), which attempt in a row this is, from the second one on also the exit code and the time of the first death in the row, and the name of the crash report in `_state`, if there is one. Deaths are in a row if no run between them lasted 10 minutes. A run that lasted less than about a minute leaves neither a `RESTART` of its own nor any Parquet data | a gap up to `START`. It begins up to about a minute (see "Abnormal termination" in [§13](#13-what-the-data-does-not-contain)) before the death or, from the second attempt on, before the **first** death in the row; runs in between that have left a `START` of their own were recording |
| `SPOT_PAIRS` | which pairs are recorded from spot and which do not exist there | |
| `CONN_CONNECTED` | connection established | |
| `CONN_DISCONNECTED` | connection lost, with the reason | a gap until this connection's next `CONN_CONNECTED`; it may have started earlier, see "Gaps" in [§13](#13-what-the-data-does-not-contain) |
| `RECONNECT` | which order-book pairs that disconnect affected | they have a gap; the book resumes at the next valid snapshot |
| `GAP` | updates are missing for a pair | the book is unknown until the next valid snapshot |
| `LAG` | an order-book connection is more than 5 s behind (`detail` says by how much) and a replacement is being opened. Or: most connections are behind and none is replaced, because the local link itself is saturated | data is intact but arrives late |
| `CONN_ROTATED` | a connection was replaced (on schedule, because of silence or lag, or because the exchange announced a shutdown); old and new ran side by side | for order books `detail` says `no loss`, `gap of about … s` or `gaps in pairs: N`; in the last case those pairs also have a `GAP`. If the old order-book connection dropped during the replacement, that is recorded only here (`the old one broke off`) |
| `CONN_FAIL`, `CONN_ROTATE_FAIL` | could not connect / replace; will retry | the gap is already marked by the disconnect / no loss |
| `PAIR_SILENT`, `MARK_SILENT`, `LIQ_SILENT` | nothing received for a long time: the connection is replaced as a check | the silence may have been genuine |
| `DELISTED` | the pair is no longer trading | no further data for it |
| `CONTRACTS` | Bybit: contracts appeared (`+`) or disappeared (`-`) | new ones are recorded from this moment |
| `SUBSCRIBE_ERROR`, `NOTICE` | the exchange rejected a subscription / sent a notice (OKX, or Binance spot announcing `serverShutdown`) | none: after `serverShutdown`, and after the OKX notice with code `64008`, the connection is replaced in advance |
| `STALL` | the recorder process itself stood still, because of PC sleep or a freeze: a check that runs every 5 s came more than 3 s late. `detail` is `the recorder stood still for about N s`. Written once per stall, with the source `binance_futures`, but it concerns every source | nothing was received or sampled meanwhile. Order-book data that was waiting in the connections is read afterwards and arrives late; if a connection did not survive, its events follow |
| `MESSAGE_ERROR` | a message could not be parsed; its beginning (up to 2000 characters) is in `detail`, at most 1000 per hour | this data is not in the files |
| `RAW_DEPTH`, `RAW_SNAP`, `RAW_OI`, `RAW_MARK` | a row could not be converted to the table (for example, a number did not fit into int64); its values are in `detail` as JSON, see below | it is missing from the regular file; after `RAW_DEPTH` the book is unknown until the next valid snapshot |
| `SUPPRESSED` | there were more than 1000 events of this kind in an hour, and the rest were only counted. The limit applies to secondary sources, and to `MESSAGE_ERROR` from any source | gaps on spot (`GAP`) are still visible from the IDs |
| `DROPPED` | some data was lost: the disk would not accept writes, or there was an internal error; `detail` says what and how much | a gap; for order books, until the next valid snapshot |
| `WRITE_ERROR`, `LIQ_BUSY`, `LIQ_TORN_LINE` | cannot write to disk, retrying / file is busy / a torn line was removed | normally the data waits in memory and is written later; see the exceptions below |
| `DISK_LOW` | low disk space, recording stopped | |
| `SNAP_FAIL`, `REST_LIMIT` | a snapshot did not arrive / the exchange throttled requests and they are paused | snapshots and open interest for that period are missing |
| `OI_FAIL`, `OI_OK` | some pairs have had no open interest five times in a row / open interest is coming again for all pairs. `OI_FAIL` is written again whenever the set of failing pairs changes; `detail` lists all of them and the last error | samples for that period are missing |
| `CONN_CLOCK_SYNC` | clock check: `recording clock correction` is how far `recv_ms` was shifted, unless it is marked `(not applied)` | |
| `CONN_CLOCK_SYNC_FAIL`, `CLOCK_JUMP` | the check failed / the Windows clock stepped by more than 500 ms relative to the recording clock | `CLOCK_JUMP` by itself affects no data. It detects wall-clock steps and may not fire when the PC sleeps, because both clocks can advance during sleep; detect sleep by the gap in the data |
| `CLOCK_OFFSET`, `CLOCK_OFFSET_FAIL` | `offset_ms` of a secondary exchange's clock, `rtt_ms` is the round trip / the measurement failed | |
| `REF_ROW` | a contract reference row could not be parsed and was skipped; the others were saved | |
| `REF_FAIL`, `MATCH_FAIL` | the contract reference / the prices for matching names were not received; will retry. `REF_FAIL` is also written when the check whether silent pairs are still trading fails (`cannot check whether silent pairs are trading`) | before the first reference arrives, OKX rows have empty `derived_coin`, `derived_qty` and `derived_pair`, while Bybit and spot wait for it and record nothing. After `MATCH_FAIL` only `derived_pair` stays empty, for contracts not matched yet. The missing values can be computed from the next `instruments` file |
| `ERROR` | internal program error; the task was restarted | check the neighbouring events |

**What `RAW_*` events hold.** `detail` is the error text, a colon, and JSON; the pair is in the `sym` column.

| `kind` | JSON | Note |
|---|---|---|
| `RAW_DEPTH` | the message's `data` object | no `recv_ms`. On spot it contains a `pu` field that Binance never sent: the recorder derives it as `U − 1` |
| `RAW_SNAP` | the REST response | no `recv_ms`, `reason` or `valid` |
| `RAW_OI` | the recorder's own tuple, not the exchange message: `[T, recv_ms, open interest]` | |
| `RAW_MARK` | the recorder's own tuple, not the exchange message: `[recv_ms, E, mark, index, funding, next_funding_ms]` | |

**When `WRITE_ERROR` does not mean "waiting in memory".** Buffers are limited: if the disk stays unavailable for too long, the
oldest data is discarded with a `DROPPED` event. In addition, one-off jobs report `WRITE_ERROR` with a traceback in `detail`: a
contract reference that could not be saved is retried about every 60 s until it is on disk, each failed attempt being one more
`WRITE_ERROR`, and a failed scan of the data folder at start concerns no recorded data at all.

If an event itself contains an invalid ID or text, it is written with empty `sym`, `prev_u`, `pu` and `u`, and everything it held goes
into `detail` as text.

## 13. What the data does not contain

* **Gaps.** While the PC is off, asleep or offline nothing is recorded, and the exchanges do not provide this data retroactively.
  * *Abnormal termination* (crash, killed process, power loss) loses up to about a minute of **every Parquet stream**: order books,
    snapshots, open interest, mark price and events. They are collected in memory and written once a minute; only liquidations are
    flushed every second. Pairs whose connection was being replaced at that moment (typically because of `LAG`) can lose
    everything since the replacement began, up to about 10 minutes.
  * *Disconnects.* If the connection was already poor before it dropped, data was arriving late and everything in transit is lost:
    reconnecting takes 2 s, but the gap measured by `E` can be a minute or more. A lagging order-book connection gets a replacement
    in advance, and then the gap only spans from the last event of the old connection to the start of the new one.
  * *Detection.* In order books a gap is visible from the IDs ([§7](#7-reconstructing-the-book)). In liquidations it is **not visible**
    from the file itself: an empty hour can mean "no liquidations" or "no connection". Check `events`.
* **Start.** Futures snapshots take 2–3 minutes to collect; spot starts after them.
* **Beginning of a book.** Until a pair's first valid snapshot its book is unknown, although updates are already being recorded.
* **New contracts.** Liquidations of new Bybit contracts start within 10 minutes of listing, those of OKX immediately, but their
  `derived_*` may be empty for up to 10 minutes. The list of order-book pairs and the set of spot pairs change only on a new start.

## 14. Version 1 recordings

Before the current layout, only Binance futures were recorded, directly into `data\depth`, `snap`, `oi` and `liquidations`. These
folders can be moved into `data\binance_futures` without changing the files; `events` stays where it is. Differences in old files:

* there is no signature inside Parquet: such a file is always `binance`, `futures`, and `reader.origin` reports version `1`;
* the CSV has no `exchange`, `market` or `derived_*` columns, and a file covers a day by `E`, not by `recv_ms`;
* `events` has no `source` column;
* the columns of `depth`, `snap` and `oi` are the same.

`reader.py` reads old and new files together. If the result also contains rows from newer files, version 1 liquidations have missing
`derived_*` values in it, so `groupby("derived_position")` silently drops them, as does any filter on `derived_*`; pass `dropna=False`
to `groupby` to see how many there are. If only version 1 files were read, the `derived_*` columns do not exist at all and
`groupby("derived_position")` raises `KeyError`. In both cases take the position from `side` (`SELL` → `long`, `BUY` → `short`).

## 15. Examples

Run these from the program folder. The dates are placeholders: substitute a period you have recorded. Times are UTC and can be given
as a string, `datetime`, `pandas.Timestamp` or milliseconds; the end of the interval is inclusive. When there is no data, the loaders
return an empty result with the usual columns (`load_depth` and `load_snap` an Arrow table, the others a DataFrame), and `replay`
yields `None` for every moment at which the book is unknown.

```python
import reader
a, b = "2026-01-15 12:00", "2026-01-15 12:05"

# the book every second; futures and spot are different sources
known, last = 0, None
for t, book in reader.replay("binance_futures", "BTCUSDT", reader.every(a, b, 1000)):
    if book:                                        # None: the book is unknown at this moment
        bids, asks = book.top(10)                   # [(price, quantity), ...], best first
        known, last = known + 1, (bids[0], asks[0])
print("seconds with a known book:", known, "last best bid and ask:", last)
```

```python
import reader
t = "2026-01-15 12:05"

# one coin on two markets: the futures price is per 1000 PEPE
_, fut = next(reader.replay("binance_futures", "1000PEPEUSDT", [t]))
_, spot = next(reader.replay("binance_spot", "PEPEUSDT", [t]))
if fut and spot:
    print("futures:", fut.top(1)[0][0][0] / 1000, "spot:", spot.top(1)[0][0][0])
```

```python
import reader
a, b = "2026-01-15 12:00", "2026-01-15 12:05"

# raw order-book updates: integers and their scale
depth = reader.load_depth("binance_spot", "ETHUSDT", a, b).to_pandas()
if len(depth):
    row = depth.iloc[0]
    print(len(depth), row["exchange"], row["market"], reader.to_float(row["bp"][:3], row["pdp"]))
    known_at = depth["recv_ms"].cummax()            # when the book after each row became known
snaps = reader.load_snap("binance_futures", "ETHUSDT", a, b).to_pandas()
if len(snaps):
    print("snapshots:", len(snaps), "valid:", snaps["valid"].sum())
```

```python
import reader
a, b = "2026-01-15 12:00", "2026-01-15 12:05"

# open interest and mark price exist for Binance futures only
oi = reader.load_oi("BTCUSDT", a, b, floats=True)
mark = reader.load_mark("BTCUSDT", a, b, floats=True)
print(oi[["recv_ms", "oi"]].tail(1), mark[["recv_ms", "mark", "index", "funding"]].tail(1), sep="\n")
```

```python
import reader
a, b = "2026-01-15 12:00", "2026-01-15 12:05"

# liquidations of three exchanges together: compare only derived_*, and drop late OKX rows
liq = reader.load_liquidations(["binance_futures", "bybit_futures", "okx_futures"], a, b, floats=True)
if len(liq):
    liq = liq[liq["recv_ms"] - liq["T"] < 60_000]
    print(liq.groupby(["exchange", "derived_position"], dropna=False).size())
btc = reader.load_liquidations("bybit_futures", a, b, pair="BTCUSDT")
```

```python
import reader
a, b = "2026-01-15 12:00", "2026-01-15 12:05"

# gaps and contract size
ev = reader.load_events(a, b)
if len(ev):
    gaps = ev[ev["kind"].isin(["CONN_DISCONNECTED", "RECONNECT", "GAP", "DROPPED"])]
    print(gaps[["ts_ms", "source", "sym", "kind"]])
ref = reader.load_instruments("okx_futures", b)
if len(ref):
    print(ref.set_index("symbol").loc["BTC-USDT-SWAP", ["contract_value", "contract_value_ccy", "derived_coins_per_unit", "derived_pair"]])
```

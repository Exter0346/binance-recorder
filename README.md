# Binance Recorder

[Русская версия](README.ru.md)

A Windows program that records crypto market microstructure data for research and backtesting: the 100 ms order-book updates of
selected Binance USDⓈ-M futures pairs with periodic snapshots, mark price, funding, open interest and liquidations, plus Binance spot
order books and the liquidation feeds of Bybit and OKX. The streams are not replayed: an update that was missed does not come again, so a
recording is useful only if you can tell where it is complete. The recorder therefore checks the continuity of every book and marks
each gap it finds, and the bundled reader returns `None` instead of a book that it cannot prove.

![The recorder window](docs/screenshot_en.png)

## What it does

- **Continuity is verified, not assumed.** Every depth message must link to the previous one (futures: `pu` equals the previous `u`;
  spot: `U − 1` does). A snapshot is marked valid only if it falls inside an unbroken chain. A break is written to the event journal, a new
  snapshot is requested, and `reader.replay()` yields `None` until the book is known again.
- **Connections are replaced make-before-break.** The new websocket is opened while the old one is still running; events that arrive
  early on the new one are held until the old one catches up, and duplicates are dropped. This is used for the planned rotation ahead
  of the exchange's 24-hour cut-off, for silent streams, and for order-book connections whose data is more than 5 seconds late.
- **Numbers are exact.** Prices and quantities go from the exchange's text to scaled `int64` without passing through a float. A value
  that does not fit is stored as text in the journal instead of being rounded. The tests check the conversion against `decimal.Decimal`.
- **One clock of its own.** Receive times come from a monotonic counter synchronised with Binance time every 10 minutes; changes to
  the Windows clock do not affect them. Rows keep the exchange's own timestamp, where it sends one, next to the local receive time, and
  the format description explains which one to use to avoid look-ahead bias.
- **Failures are contained.** Parquet files are written as `.part`, flushed with `fsync` and renamed; a line torn by a power cut is
  removed from a CSV before new rows are appended; an OS-level file lock prevents two recorders from writing to one folder. Order-book
  queues are bounded, and whatever has to be discarded is journalled as `DROPPED`. Trouble with spot, Bybit or OKX does not stop the
  futures recording.
- **The data is documented.** [FORMAT.md](FORMAT.md) describes every file and column, including what each exchange's liquidation feed
  leaves out and how the meaning of `side` differs between them.

| Source | Recorded |
|---|---|
| Binance USDⓈ-M futures | depth changes (100 ms stream), REST snapshots (1000 levels), mark and index price, funding rate, open interest, liquidations, contract reference |
| Binance spot | depth changes and snapshots of the same pairs, where they exist on spot |
| Bybit, OKX | liquidations of all perpetual contracts (Bybit: USDT-margined), contract reference |

Only public endpoints are used. No API key is needed, and there is nowhere to enter one.

## How it works

```mermaid
flowchart LR
    WS["Exchange websockets<br/>Binance, Bybit, OKX"]
    REST["Exchange REST<br/>snapshots, open interest,<br/>contracts, server time"]

    subgraph REC["recorder: one asyncio process"]
        LINE["connection.py<br/>one connection per stream group,<br/>two during a replacement"]
        NET["net.py<br/>requests, recording clock"]
        BOOKS["sources/books.py<br/>chain of update IDs,<br/>snapshot validation"]
        OTHER["other sources/ modules<br/>mark price, open interest,<br/>liquidations, contracts"]
        ENGINE["engine.py<br/>buffers, status, stop"]
        WRITER["writer.py, tables.py<br/>writer thread:<br/>text to int64, files"]
    end

    WS --> LINE
    REST --> NET
    LINE --> BOOKS
    LINE --> OTHER
    NET --> BOOKS
    NET --> OTHER
    BOOKS --> ENGINE
    OTHER --> ENGINE
    ENGINE --> WRITER
    WRITER --> PARQUET[("Parquet<br/>one file per minute")]
    WRITER --> CSV[("CSV<br/>liquidations, contracts")]
    ENGINE -- "status.json" --> GUI["gui.pyw<br/>separate process"]
    GUI -- "stop file" --> ENGINE
    PARQUET --> READER["reader.py<br/>loading, book replay"]
    CSV --> READER
```

The recorder has no user interface. The window starts it as a detached process and talks to it only through files, so closing the window
does not stop the recording, and any other program can control it the same way. Between the two stands a small supervisor process that starts
the recorder again if it dies. The contract is in [docs/STATUS.md](docs/STATUS.md).

## Quick start

You need Windows, Python 3.11, 3.12 or 3.13, and more than 30 GB of free space on the data disk (below that the recorder stops by itself).
It is developed and tested on Python 3.11; the pinned dependencies install on 3.11–3.13, but not on 3.14.

```bat
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

**With the window:** double-click `run.bat`, set the number of pairs and press Start. Stop it with the same button. The language is
switched with RU | EN to the right of the timer, and the choice is remembered; until you make one, it is Russian on a Russian Windows
and English on any other. If the window runs into an error, it shows a message and writes the traceback to `data\_state\gui_error.txt`.

Recording goes on until you press Stop: if the recorder crashes or is killed, it is started again within seconds, and the journal gets a
`RESTART` event. To have it go on after a reboot or a power cut as well, tick "Resume after reboot": Windows then runs `resume.pyw` when you
log on. If you had stopped the recording yourself, it does nothing.

Under the timer the window shows the total recorded time: every minute for which there are Binance futures order books, counted once. To
include recordings from another folder or PC, run `python recorded_time.py import D:\old\data --label "Old PC"`. The data stays where it
is, only the covered minutes are added to `data\_state\recorded_history.json`.

**From a console:**

```bat
python -m recorder 20
python -m recorder 80 --data-dir D:\market-data
python -m recorder 80 --supervise
```

The number is how many pairs to record, 1 to 150 (80 if omitted). Ctrl+C stops the recorder cleanly. With `--supervise` it is started again
if it dies, as it is from the window.

The pairs are the first ones listed in `pairs.txt`. The file is created at the first start with a default list; edit it and
restart the recording. After a start it takes 2–3 minutes until 80 futures books have their first snapshot; spot begins after that.

## Reading the data

```python
import reader

a, b = "2026-01-15 12:00", "2026-01-15 12:05"               # UTC; use a period you have recorded

# the futures book once a second
for t, book in reader.replay("binance_futures", "BTCUSDT", reader.every(a, b, 1000)):
    if book is None:                                        # the book is not known at this moment
        continue
    bids, asks = book.top(5)                                # [(price, quantity), ...], best first
    print(t, bids[0], asks[0])

depth = reader.load_depth("binance_futures", "BTCUSDT", a, b)          # pyarrow.Table of exact integers
mark = reader.load_mark("BTCUSDT", a, b, floats=True)                  # pandas.DataFrame
liq = reader.load_liquidations(["binance_futures", "bybit_futures", "okx_futures"], a, b, pair="BTCUSDT")
print(depth.num_rows, len(mark), len(liq))
```

`replay` yields one `Book` object that is updated in place, so take what you need from it before moving on.

A row of `load_depth` is one exchange message (the four lists are shortened here):

| Column | Value | Meaning |
|---|---|---|
| `exchange`, `market`, `sym` | `binance`, `futures`, `BTCUSDT` | where it comes from |
| `E`, `T` | `1798389155626`, `1798389155625` | exchange time: message sent, update made (ms) |
| `U`, `u`, `pu` | `12558363208777`, `12558363213955`, `12558363208700` | first and last update ID, last ID of the previous message |
| `recv_ms` | `1798389155756` | when it arrived here, 130 ms later |
| `pdp`, `qdp` | `1`, `3` | decimal places of prices and quantities |
| `bp`, `bq` | `[…, 497435, 498121, 498817]`, `[…, 0, 174, 3551]` | bids: 49743.5 is gone, 49812.1 now holds 0.174, 49881.7 holds 3.551 |
| `ap`, `aq` | `[500155, 500168, …]`, `[33, 83, …]` | asks: 50015.5 now holds 0.033, 50016.8 holds 0.083 |

More examples, for snapshots, open interest, events and contract sizes, are in [FORMAT.md](FORMAT.md#15-examples).

## Files on disk

Dates and hours are UTC. Parquet files cover one minute and hold all pairs, sorted by pair.

```
data\
  binance_futures\
    depth\2026-12-27\14\seg_20261227T140000012345.parquet    order-book changes
    snap\…                                                   order-book snapshots
    mark\…                                                   mark price, index price, funding rate
    oi\…                                                     open interest
    liquidations\2026-12-27.csv
    instruments\2026-12-27T140002.csv                        contract reference
  binance_spot\      depth\…  snap\…  instruments\…
  bybit_futures\     liquidations\…  instruments\…
  okx_futures\       liquidations\…  instruments\…
  events\…                                                   journal: starts, disconnects, gaps, clock checks
  _state\                                                    locks, status.json, stop file, crash reports, what to resume after a
                                                             reboot, language of the window, covered time of earlier recordings
  FORMAT.md                                                  copy of the format description
```

## Project layout

```
recorder\
  cli.py            command line, single-instance lock, crash reports
  supervisor.py     starts the recorder again if it dies, resumes it after a reboot
  engine.py         buffers between network and disk, clock synchronisation, status file, orderly stop
  connection.py     websocket connections and their replacement
  net.py            recording clock, REST requests
  tables.py         Parquet schemas, CSV columns, exact number conversion
  writer.py         everything that writes to the data folder
  derived.py        derived_* columns that make exchanges comparable
  codes.py          codes used in status.json
  config.py         endpoints, limits, timeouts
  sources\
    base.py             common to all sources: tasks, REST limits, contract lists, liquidations, watchdog
    books.py            order books: chain check, snapshots, late connections
    binance_futures.py  choice of pairs, mark price, open interest, liquidations
    binance_spot.py
    bybit.py
    okx.py
reader.py           loads the files and rebuilds order books; does not depend on the recorder
gui.pyw             the window (tkinter)
gui_i18n.py         its texts in English and Russian
autostart.py        the "Resume after reboot" box
resume.pyw          what Windows runs at logon if the box is ticked
recorded_time.py    the total recorded time shown in the window
run.bat             opens the window without a console
tests\              tests and the simulated exchange they run against
```

## Tests

```bat
pip install -r requirements-dev.txt
ruff check .
pytest
```

The suite runs in about a minute and needs neither a network nor recorded data: the real recorder runs against simulated exchanges on
virtual time. The simulator keeps its own order books, so a recording can be compared with what the exchange really had. The same
commands run in GitHub Actions on Windows with Python 3.11.

## Limitations

- **Completeness depends on your connection.** Gaps are detected and marked, not prevented, and exchanges do not backfill them. In an
  early session of about 5 hours with 80 pairs on a home connection there were 32 disconnects, which left 320 marked gaps; on
  average 1.8% of the time was missing per pair.
- **The recorder and the window run on Windows only** (`msvcrt` file lock, `ctypes.windll`, `winreg`, `os.startfile`). `reader.py` is portable.
- **An automatic restart does not fill the gap.** The recorder is started again only when its process has ended, not when it hangs: then the
  window says that it is not responding. After a reboot nothing is recorded until you log on, and only if "Resume after reboot" is ticked and
  the entry is not switched off among the startup apps of the Task Manager. While the recorder is down after a crash, the window shows where
  the report is (`data\_state\crash.txt`), with a button to open it; afterwards it is `crash_<UTC time>.txt` in the same folder.
- **A hard kill or a power cut** loses up to about a minute of the Parquet streams, and up to 10 minutes for pairs whose late connection
  was being replaced at that moment. Liquidations are written every second.
- **Disk space:** roughly 4 GB per day for 80 pairs, measured on a quiet day; expect two to three times as much on a busy one. The window
  warns below 60 GB of free space, and the recorder stops itself below 30 GB. It never deletes recorded data.
- **A snapshot has limited depth.** Futures snapshots hold 1000 levels per side, which for BTC is only about ±0.25% of the price. Beyond
  that range only levels that changed during the recording are known.
- **Liquidation feeds are not complete.** Binance publishes only the largest liquidation per pair per second, and OKX states that its
  feed does not contain all of them.
- **Access:** Binance futures endpoints are restricted in some jurisdictions. The recorder does nothing to work around that.

Not affiliated with Binance, Bybit or OKX. Nothing here is financial advice. The recorded market data may be subject to the terms
of the exchanges it comes from.

## License

[MIT](LICENSE) © 2026 Exter

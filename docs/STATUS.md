# Recorder control and status contract

The recorder is a separate process without a user interface. Any program (the bundled window, a script, a service
wrapper) starts it, on its own or under a [supervisor](#supervisor) that starts it again if it dies, watches it and stops
it through the files described here. The recorder never writes display text into `status.json`: it writes **codes with
parameters**, and whoever shows them turns a code into words. The codes are string enums in [`recorder/codes.py`](../recorder/codes.py); that module and `recorder/config.py` use the standard library only, so
importing them does not load pyarrow or websockets.

Every code is unique across all groups below, so a single flat translation table is enough.

## 1. Starting

```
python -m recorder [count] [--data-dir DIR] [--supervise]
```

* Run it from the project root (the folder that contains the `recorder` package).
* `count`: how many pairs to record, 1 to 150, default 80 (`config.PAIRS_DEFAULT`, `config.PAIRS_MAX`).
* `--data-dir`: default `data` in the project root (`config.DATA_DIR`).
* `--supervise`: start the recorder again whenever it dies, see [Supervisor](#supervisor).
* With a console it logs to stderr. Under `pythonw.exe` it is silent.
* To let it outlive its parent on Windows: `pythonw.exe` with
  `creationflags=DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP` and `cwd` set to the project root.
* The `pythonw.exe` of a virtual environment is a small launcher that starts the real interpreter as its child. The process id
  known to the parent then differs from `pid` in `status.json`, but the exit code is passed on. Always use `pid` from the status.

### Exit codes (`codes.ExitCode`)

| Code | Name | Meaning |
|---|---|---|
| 0 | `OK` | stopped on request, by Ctrl+C or for lack of disk space; everything received is on disk |
| 1 | `CRASH` | unexpected exception, or the program could not start at all |
| 2 | `USAGE` | bad command line |
| 3 | `ALREADY_RUNNING` | another recorder is writing to the same data folder; the running one is not affected |
| 4 | `INCOMPLETE` | stopped, but part of the data could not be written to disk; `state` is `error` |
| 5 | `NO_LIBRARY` | a library from `requirements.txt` is not installed |

If the process is gone and `status.json` of this run has `state` `disk` or `error`, show that state rather than the exit code: such
a run may end within seconds of its start.

### Supervisor

`python -m recorder --supervise` takes the same arguments, runs the recorder as a child process and starts it again when it dies: after 5 s,
then after 10, 20, 40 and 60 s, and then every 60 s for as long as it takes. After a run of 10 minutes or more the next pause is 5 s again
(`config.RESTART_*`). The journal of the new run begins with a `RESTART` event, which also tells when the first death in a row was.

* The recorder is not started again if it has stopped by itself, that is, with exit code 0 or 4 and a final `state` (`stopped`, `disk`,
  `error`) on disk; if its exit code is 2, 3 (and the folder is still taken) or 5, because it would only fail again; or if it was asked to
  stop. An exit code of 0 without a final `state` counts as a death: Windows may end a process like that when it shuts down.
* The supervisor then ends too, with the exit code of the recorder; 0 if it was asked to stop while the recorder was down.
* A second supervisor, or one for a folder where a recorder is already running on its own, ends at once with 3 and touches nothing.
* While recording is wanted there is `wanted.json`. After a power cut or a reboot it is still there, and `resume.pyw` starts a supervisor with
  the `count` it holds. `resume.pyw` does nothing without this file, if a recording is running, or if the last run in `status.json` has a
  final `state` or a `stop` file of its own. It looks only at the default data folder.
* After exit code 5 `wanted.json` stays: once the library is installed, the next `resume.pyw` goes on.
* The "Resume after reboot" box of the window makes Windows run `resume.pyw` at logon: a value `BinanceRecorder-<checksum of the path>` in
  `HKEY_CURRENT_USER\Software\Microsoft\Windows\CurrentVersion\Run`. The box is ticked if the value is the command the window would write.
  Ticking it while nothing is running removes a `wanted.json` left over from a recording that was cut off.
* If the supervisor itself is killed, the recorder goes on alone, and nobody starts it again until the next `resume.pyw` or start.

## 2. Files in `<data>/_state`

| File | Written by | Purpose |
|---|---|---|
| `lock` | recorder | its first byte is locked while the process lives; Windows releases the lock however the process ends |
| `supervisor.lock` | supervisor | the same for the supervisor |
| `wanted.json` | supervisor | recording is wanted: `{"count": 80}`. Removed by whoever stops the recording, and by the supervisor when it ends by itself (except with exit code 5) |
| `restart.json` | supervisor | the recorder is down and will be started again: `{"exit_code": 1, "attempt": 2, "next_ms": 1798389000000}`, the last one being the time of the next start (Unix ms). The recorder removes it when it starts |
| `status.json` | recorder | the state, rewritten once a second (atomically, through `status.tmp`) |
| `stop` | the controlling program | request to stop |
| `crash.txt` | recorder | traceback of an unexpected exception in the latest run |
| `crash_<UTC time>.txt` | recorder | tracebacks of earlier runs, the latest 20 |
| `gui.json` | the bundled window | the language chosen in it: `{"language": "en"}` or `"ru"` |
| `gui_error.txt` | the bundled window | tracebacks of unexpected errors of the window itself, appended |
| `recorded_history.json` | `recorded_time.py import` | the time covered by earlier recordings kept elsewhere, see "Total recorded time" below |
| `recorded_time.json` | the bundled window | cache: the time covered by every finished hour of this folder. Can be deleted, the window builds it again |

The recorder neither reads nor deletes the files of the window.

**Is it running?** Open `lock` for reading and read one byte. `PermissionError` means that it is running; if the byte can be read or the
file does not exist, it is not. Check this *before* reading `status.json`: if the process is gone by then, the status on disk is final.
`supervisor.lock` tells the same about the supervisor. If it is locked, the recording goes on even while the recorder itself is down: then
there is a `restart.json`, and `status.json` is what the dead run has left. Without a locked `supervisor.lock` ignore `restart.json`.

**Status.** At a start the recorder deletes the `status.json`, `stop` and `restart.json` left by the previous run, so for about a second there
is no status. Reading may collide with the file being replaced: on `OSError` keep the previous status and try again. If the file is not JSON (a
power cut can damage it) or has another `format` or none (another version left it), act as if there were no status.
`seq` changes with every write. If the process runs but `seq` has not changed for 30 s, the recorder does not respond.

**Stopping.** Write the `run_id` from `status.json` into `stop`, nothing else, no line break. Within a second or two `state` becomes
`stopping`, the recorder closes the connections, writes the last rows, puts the final status on disk and exits. A `stop` file with a
different `run_id` is ignored, so a late request cannot stop the next run. In a console Ctrl+C does the same; Ctrl+Break ends the
process at once and loses the current minute.

Under a supervisor remove `wanted.json` as well: from then on the recorder is not started again, however it ends, and a supervisor that is
waiting to start it ends within a second. A `stop` with the `run_id` in `status.json`, even if that run is dead, has the same effect; without a
status `wanted.json` is the only way. If the recorder was being started at that very moment, it comes up with a new `run_id`: write that one
into `stop` too.

**Crash.** After an unexpected exception there is a `crash.txt`, the exit code is 1, and `status.json` still shows
`starting`, `recording` or `stopping` although `lock` is free; if it happened within about a second of the start, there is no
`status.json`. A power cut looks the same, but leaves no `crash.txt`. At the next start the recorder renames `crash.txt` to
`crash_<UTC time>.txt`; other programs need not delete it. The file belongs to a given launch only if it was modified after that launch: a
process that failed before taking the lock (a missing library) leaves an older `crash.txt` as it was.

**Killing a hung process.** Windows reuses process ids. Before killing `pid`, check that the creation time of that process equals `started`
(`psutil.Process(pid).create_time()`) and that its command line contains the arguments `-m` and `recorder`. Under a supervisor remove
`wanted.json` first, or it will start the recorder again.

**Total recorded time.** The window shows how many minutes are covered by order books of Binance futures: in this folder, in
`recorded_history.json`, and the current minute while data is coming in. A minute found in several places counts once. The files in
`depth` are counted by name, one minute each; version 1 files of up to 15 minutes (no microseconds in the name) by the arrival times in
their footers. A minute counts as soon as it has a file, whether or not every pair is complete in it. `recorded_history.json` may also be
written by hand or by another program; if it is missing or damaged, there are no earlier recordings:

```json
{"format": 1, "entries": [
  {"label": "Old PC", "note": "spring", "covered": [[1767225600000, 1767229200000], [1767232800000, 1767232860000]]}
]}
```

`covered` is a list of intervals `[start, end)` in Unix milliseconds, UTC. They may overlap each other, other entries and this folder. The
window reads the file again once a minute.

## 3. `status.json`

UTF-8 JSON, one object. "Main source" is Binance futures.

| Field | Type | Meaning |
|---|---|---|
| `format` | int | version of this contract, now 1 (`codes.STATUS_FORMAT`) |
| `run_id` | string | identifies this run; goes into `stop` |
| `pid` | int | process id |
| `started` | float | creation time of the process, Unix seconds, as given by psutil |
| `count` | int | how many pairs were requested |
| `state` | string | `starting`, `recording`, `stopping`, `stopped`, `disk`, `error`: see below |
| `reason` | message or null | why it stopped; null while it has not been asked to |
| `notes` | list of messages | what came of `pairs.txt`; empty if there is nothing to say |
| `seq` | int | recording clock at the moment of writing, ms; compare for equality only |
| `elapsed_s` | int | seconds since the start |
| `pairs_total` | int | pairs being recorded; 0 until they are chosen |
| `pairs_alive` | int | of them not delisted |
| `pairs_live` | int | of those, receiving changes right now |
| `pairs_synced` | int | of those not delisted, with a valid snapshot for the current unbroken chain of changes |
| `pairs_first` | int | of those not delisted, still waiting for their very first valid snapshot |
| `offline_s` | int | seconds without a change for any pair; 0 if connected. Also grows while `starting` |
| `disk_bad` | bool | files of the main source are not being written |
| `problems` | list of messages | what is wrong with the main source right now; recomputed every second |
| `updates_s` | int | book changes per second, main source |
| `liquidations` | object | rows today (UTC) by source: `binance_futures`, `bybit_futures`, `okx_futures` |
| `liquidations_today` | int | their sum |
| `oi_samples` | int | open interest measurements in this run |
| `day` | string | the UTC date "today" refers to, `YYYY-MM-DD` |
| `sources` | list of objects | one entry per exchange section, always four, in this order: `binance_futures`, `binance_spot`, `bybit_futures`, `okx_futures` |
| `bytes_today`, `bytes_total`, `bytes_run` | int | written today (UTC), size of the data folder, written in this run |
| `free_bytes` | int or null | free disk space; null: not known (yet) |
| `low_space` | bool | less than 60 GB free (`config.WARN_FREE_GB`); at 30 GB (`config.STOP_FREE_GB`) the recorder stops by itself |
| `reconnects`, `gaps`, `snapshots` | int | connection breaks, gaps in the books, snapshots; main source, this run |
| `clock_known` | bool | exchange time has been measured |
| `pc_diff_ms` | int | PC clock minus exchange clock, ms; does not affect the data |
| `error` | message or null | the latest trouble of the main source; it stays after the trouble has passed |
| `error_ms` | int or null | when it happened, Unix ms |

A **message** is an object with a `code` and, next to it, the parameters of that code: `{"code": "DISK_LOW", "free_gb": 29.8, "limit_gb": 30}`.

### `state` (`codes.State`)

| Value | Meaning |
|---|---|
| `starting` | measuring exchange time, choosing pairs; nothing is recorded yet |
| `recording` | connections are open or being opened |
| `stopping` | writing the last rows |
| `stopped` | stopped on request, all data is on disk |
| `disk` | stopped by itself because of low disk space, all data is on disk |
| `error` | stopped (see `reason`), but part of the data could not be written |

## 4. Messages

The wording of every code, in English and in Russian, is in [`gui_i18n.py`](../gui_i18n.py), the single source of the text a user sees.

### `reason` (`codes.StopReason`)

| Code | Parameters | Meaning |
|---|---|---|
| `STOP_REQUESTED` | | the `stop` file |
| `INTERRUPTED` | | Ctrl+C in a console |
| `DISK_LOW` | `free_gb` (one decimal), `limit_gb` | too little disk space |

If `state` is `error`, say next to any of them that part of the data was not written to disk.

### `error` (`codes.Trouble`) and `error.action` (`codes.Action`)

`error` always has the key `action`: a code or null. The full sentence is the text of `code`, followed, if there is an action, by a comma, a
space and the text of `action`. Where only the cause is wanted, leave the action out.

| `code` | Parameters | Meaning |
|---|---|---|
| `NO_INTERNET` | | the host name could not be resolved |
| `EXCHANGE_TIMEOUT` | | no answer in time |
| `EXCHANGE_UNREACHABLE` | | any other network error |
| `REQUEST_REFUSED` | `status`: HTTP status, `body`: up to 200 characters of the answer | a REST request was refused |
| `INSTRUMENTS_EMPTY` | | the exchange sent an empty instrument list |
| `CONNECTION_LOST` | | a websocket closed while being set up |
| `CONNECTION_REFUSED` | `status`: HTTP status | a websocket was refused |
| `UNEXPECTED_ERROR` | `error`: type and text of the exception | none of the above |
| `INTERNAL_ERROR` | `error`: repr of the exception | a task of the recorder failed and was restarted |
| `DATA_STOPPED` | | a connection went silent |
| `SUBSCRIPTION_REJECTED` | | the exchange answered a subscription with an error |
| `SUBSCRIPTION_UNCONFIRMED` | | the exchange did not answer a subscription in time |
| `CONNECTION_DROPPED` | | a working connection broke off |
| `REQUESTS_LIMITED` | | the exchange limited REST requests |
| `SNAPSHOT_FAILED` | `pair` | a snapshot request failed |
| `PAIRS_SILENT` | `pairs`: list of up to three names | no changes for these pairs on a live connection |
| `OPEN_INTEREST_FAILED` | | open interest did not arrive five times in a row |
| `DISK_WRITE_FAILED` | | a file could not be written |
| `DATA_LOST` | | rows had to be discarded |
| `LIQ_FILE_BUSY` | | the liquidations file is locked by another program |
| `DISK_TOO_SLOW` | | the write queue overflowed |

| `action` | Comes with |
|---|---|
| `CONNECTING_AGAIN` | network errors while connecting |
| `TRYING_AGAIN` | network errors while choosing pairs at the start |
| `RECONNECTING` | `DATA_STOPPED`, `SUBSCRIPTION_REJECTED`, `SUBSCRIPTION_UNCONFIRMED` |
| `REPLACING_CONNECTION` | `PAIRS_SILENT` |
| `RETRYING` | `DISK_WRITE_FAILED` |
| `WRITING_LATER` | `LIQ_FILE_BUSY` |

Example: `{"code": "NO_INTERNET", "action": "CONNECTING_AGAIN"}` is `no internet connection, connecting again`. The network codes
(`NO_INTERNET` to `UNEXPECTED_ERROR`) also occur with `action` null, when exchange time could not be measured.

### `problems[]` (`codes.Problem`)

| Code | Parameters | Meaning |
|---|---|---|
| `REQUESTS_PAUSED` | | REST requests are paused at the demand of the exchange |
| `NO_SNAPSHOTS` | `pairs`: count | snapshot requests fail |
| `NO_OPEN_INTEREST` | | for some pairs it has not arrived five times in a row |
| `NO_MARK_PRICE` | `pairs`: count | none for these pairs for more than two minutes |
| `NO_LIQUIDATIONS` | `minutes` | not one on the whole market |
| `LIQ_ROWS_WAITING` | | the liquidations file cannot be opened, rows wait in memory. Gone as soon as they are saved, also to `<date>_2.csv` |

### `notes[]` (`codes.Note`)

| Code | Parameters | Meaning |
|---|---|---|
| `PAIRS_NOT_TRADING` | `pairs`: up to 8 names, `more`: how many beyond those (0 or more) | requested in `pairs.txt` but not trading |
| `PAIRS_ADDED` | `matched`, `added` | `pairs.txt` has fewer usable pairs than requested; topped up with the most traded ones |

### `sources[]` (`codes.SourceCode`)

Each entry is a message with two more keys: `id`, the source, and `ok`: true (being recorded), false (trouble) or null (still connecting, or
nothing to do).

| Code | Parameters | `ok` | Meaning |
|---|---|---|---|
| `PAIRS_LIVE` | `live`, `total` | true or false | order book sources: pairs receiving changes |
| `LIQUIDATIONS` | `count` | true | liquidation sources: rows today |
| `CONNECTING` | | null | connecting, or reconnecting for a few seconds |
| `WAITING_FOR_FUTURES` | | null | spot starts when the futures books are complete |
| `NO_SUCH_PAIRS` | | null | none of the chosen pairs exists on spot |
| `NO_CONNECTION` | `seconds` | false | no connection for that long |
| `RATE_LIMITED` | | false | REST requests are paused at the demand of the exchange |
| `TASK_FAILED` | | false | a task failed and has been restarted |
| `NOT_SAVED` | | false | data arrives but is not written to disk |
| `STATUS_FAILED` | | false | the state of this source could not be determined; recording goes on |

## 5. Example

```json
{
  "format": 1, "run_id": "9012-69483304958800", "pid": 9012, "started": 1798388504.21, "count": 80,
  "state": "recording", "reason": null,
  "notes": [{"code": "PAIRS_NOT_TRADING", "pairs": ["OLDUSDT"], "more": 0}],
  "seq": 1798389962308, "elapsed_s": 1457,
  "pairs_total": 80, "pairs_alive": 80, "pairs_live": 80, "pairs_synced": 80, "pairs_first": 0,
  "offline_s": 0, "disk_bad": false, "problems": [{"code": "NO_LIQUIDATIONS", "minutes": 12}],
  "updates_s": 490, "liquidations_today": 5758,
  "liquidations": {"binance_futures": 5628, "bybit_futures": 70, "okx_futures": 60},
  "oi_samples": 3879, "day": "2026-12-27",
  "sources": [
    {"id": "binance_futures", "ok": true, "code": "PAIRS_LIVE", "live": 80, "total": 80},
    {"id": "binance_spot", "ok": true, "code": "PAIRS_LIVE", "live": 41, "total": 41},
    {"id": "bybit_futures", "ok": true, "code": "LIQUIDATIONS", "count": 70},
    {"id": "okx_futures", "ok": false, "code": "NO_CONNECTION", "seconds": 95}
  ],
  "bytes_today": 856366328, "bytes_total": 856366329, "bytes_run": 69586040,
  "free_bytes": 717634412544, "low_space": false,
  "reconnects": 1, "gaps": 0, "snapshots": 231, "clock_known": true, "pc_diff_ms": -882,
  "error": {"code": "CONNECTION_DROPPED", "action": null}, "error_ms": 1798389000000
}
```

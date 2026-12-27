"""Command line, the lock against a second instance, console output and crash reports."""
import argparse
import asyncio
import ctypes
import logging
import msvcrt
import os
import queue
import signal
import sys
import time
import traceback
from datetime import UTC, datetime
from logging.handlers import QueueHandler, QueueListener
from pathlib import Path
from typing import BinaryIO

import psutil

from .codes import ExitCode, State, StopReason
from .config import DATA_DIR, PAIRS_DEFAULT, PAIRS_MAX
from .engine import Recorder

log = logging.getLogger(__name__)

CRASHES_KEPT = 5
ES_CONTINUOUS, ES_SYSTEM_REQUIRED = 0x80000000, 0x00000001


def pair_count(text: str) -> int:
    if not text.isdecimal() or not 1 <= int(text) <= PAIRS_MAX:
        raise argparse.ArgumentTypeError(f"must be a whole number from 1 to {PAIRS_MAX}")
    return int(text)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m recorder", description="Record Binance order books, open interest, mark price and "
                                     "liquidations (plus liquidations of Bybit and OKX) to Parquet and CSV files. Ctrl+C stops it cleanly.")
    parser.add_argument("count", nargs="?", type=pair_count, default=PAIRS_DEFAULT,
                        help=f"how many pairs to record, 1 to {PAIRS_MAX}: the first ones of pairs.txt (default: %(default)s)")
    parser.add_argument("--data-dir", type=Path, default=DATA_DIR, metavar="DIR", help="where to write (default: %(default)s)")
    return parser.parse_args(argv)


def take_lock(path: Path) -> BinaryIO | None:
    """A file lock held by Windows: it disappears by itself however the process ends, even in a power cut."""
    f = open(path, "ab+")           # noqa: SIM115  the lock lives as long as the file is open
    for _ in range(10):
        try:
            f.seek(0)
            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
            if f.seek(0, 2) == 0:
                f.write(b"1")
                f.flush()
            return f
        except OSError:
            time.sleep(0.1)
    f.close()
    return None


def set_crash_aside(state_dir: Path) -> None:
    """The traceback of an earlier crash becomes crash_<UTC time>.txt; the latest few are kept."""
    crash = state_dir / "crash.txt"
    try:
        when = datetime.fromtimestamp(crash.stat().st_mtime, UTC)
        os.replace(crash, state_dir / f"crash_{when:%Y%m%dT%H%M%S}.txt")
        for old in sorted(state_dir.glob("crash_*.txt"))[:-CRASHES_KEPT]:
            old.unlink()
    except OSError:                                             # usually: there was no crash
        pass


def log_to_console() -> QueueListener:
    """Log to stderr from a thread of its own: selecting text in a Windows console suspends whoever writes to it, and that must not
    be the event loop."""
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)-7s %(message)s"))
    lines = queue.SimpleQueue()
    logging.getLogger().addHandler(QueueHandler(lines))
    logging.getLogger("recorder").setLevel(logging.INFO)
    listener = QueueListener(lines, handler)
    listener.start()
    return listener


async def record(count: int, data: Path) -> State:
    recorder = Recorder(count, data)

    def interrupted(*_):
        recorder.loop.call_soon_threadsafe(recorder.finish, StopReason.INTERRUPTED, "interrupted (Ctrl+C)")
    signal.signal(signal.SIGINT, interrupted)
    return await recorder.run()


def main() -> None:
    if sys.stderr is None:                                      # pythonw: no console, but argparse and logging still write
        sys.stderr = open(os.devnull, "w", encoding="utf-8")    # noqa: SIM115
    args = parse_args()
    data = args.data_dir.resolve()
    state_dir = data / "_state"
    state_dir.mkdir(parents=True, exist_ok=True)
    console = log_to_console()
    lock = take_lock(state_dir / "lock")
    if lock is None:
        log.error("another recorder is already writing to %s", data)
        code = ExitCode.ALREADY_RUNNING
    else:
        for name in ("stop", "status.json"):                    # left over from the previous run
            try:
                (state_dir / name).unlink(missing_ok=True)
            except OSError:
                pass
        set_crash_aside(state_dir)
        psutil.Process().nice(psutil.BELOW_NORMAL_PRIORITY_CLASS)
        # The PC does not go to sleep while recording; the screen may go dark
        ctypes.windll.kernel32.SetThreadExecutionState(ES_CONTINUOUS | ES_SYSTEM_REQUIRED)
        log.info("recording %d pairs to %s", args.count, data)
        try:
            state = asyncio.run(record(args.count, data))
            code = ExitCode.INCOMPLETE if state == State.ERROR else ExitCode.OK
            log.info("stopped, exit code %d", code)
        except Exception:
            (state_dir / "crash.txt").write_text(traceback.format_exc(), encoding="utf-8")
            log.exception("crashed")
            code = ExitCode.CRASH
    console.stop()                                              # prints what is still queued
    os._exit(code)                                              # do not wait for network threads that hang

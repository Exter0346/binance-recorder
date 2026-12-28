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

from .codes import ExitCode, State, StopReason
from .config import DATA_DIR, PAIRS_DEFAULT, PAIRS_MAX

log = logging.getLogger(__name__)

CRASHES_KEPT = 20           # in a series of crashes the first report is the one that tells the cause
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
    parser.add_argument("--supervise", action="store_true", help="start the recorder again whenever it dies, until it is stopped")
    parser.add_argument("--restarted", metavar="WHY", help=argparse.SUPPRESS)      # from the supervisor, for the journal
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


def remove(path: Path) -> None:
    """Windows does not delete a file somebody is reading, and the window reads some of these every second: a few more attempts."""
    for _ in range(10):
        try:
            return path.unlink(missing_ok=True)
        except OSError:
            time.sleep(0.1)


def set_crash_aside(state_dir: Path) -> str | None:
    """The traceback of an earlier crash becomes crash_<UTC time>.txt; the latest few are kept. -> its new name."""
    crash = state_dir / "crash.txt"
    try:
        name = f"crash_{datetime.fromtimestamp(crash.stat().st_mtime, UTC):%Y%m%dT%H%M%S}.txt"
        os.replace(crash, state_dir / name)
    except OSError:                                             # usually: there was no crash
        return None
    for old in sorted(state_dir.glob("crash_*.txt"))[:-CRASHES_KEPT]:
        remove(old)
    return name


def keep_awake() -> None:
    """The PC does not go to sleep while this process lives; the screen may go dark."""
    ctypes.windll.kernel32.SetThreadExecutionState(ES_CONTINUOUS | ES_SYSTEM_REQUIRED)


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


async def record(count: int, data: Path, restarted: str | None) -> State:
    from .engine import Recorder  # main() has loaded it already

    recorder = Recorder(count, data)
    if restarted:
        recorder.event("RESTART", restarted)

    def interrupted(*_):
        recorder.loop.call_soon_threadsafe(recorder.finish, StopReason.INTERRUPTED, "interrupted (Ctrl+C)")
    signal.signal(signal.SIGINT, interrupted)
    return await recorder.run()


def main() -> None:
    if sys.stderr is None:                                      # pythonw: no console, but argparse and logging still write
        sys.stderr = open(os.devnull, "w", encoding="utf-8")    # noqa: SIM115
    args = parse_args()
    if not args.supervise:                                      # which does without these large libraries
        try:
            from . import engine  # noqa: F401
        except ModuleNotFoundError:
            traceback.print_exc()
            sys.exit(ExitCode.NO_LIBRARY)
    data = args.data_dir.resolve()
    state_dir = data / "_state"
    state_dir.mkdir(parents=True, exist_ok=True)
    console = log_to_console()
    if args.supervise:
        from .supervisor import supervise
        code = supervise(args.count, data)
    elif (lock := take_lock(state_dir / "lock")) is None:       # noqa: F841  held until the process ends
        log.error("another recorder is already writing to %s", data)
        code = ExitCode.ALREADY_RUNNING
    else:
        for name in ("stop", "status.json", "restart.json"):    # left over from the previous run
            remove(state_dir / name)
        crash = set_crash_aside(state_dir)
        keep_awake()
        log.info("recording %d pairs to %s", args.count, data)
        try:
            state = asyncio.run(record(args.count, data, args.restarted and f"{args.restarted}, {crash or 'no crash report'}"))
            code = ExitCode.INCOMPLETE if state == State.ERROR else ExitCode.OK
            log.info("stopped, exit code %d", code)
        except Exception:
            (state_dir / "crash.txt").write_text(traceback.format_exc(), encoding="utf-8")
            log.exception("crashed")
            code = ExitCode.CRASH
    console.stop()                                              # prints what is still queued
    os._exit(code)                                              # do not wait for network threads that hang

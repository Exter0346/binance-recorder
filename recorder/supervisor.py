"""Keeps the recording going until it is stopped on purpose: runs the recorder as a child process and starts it again if it dies.

`python -m recorder --supervise [count] [--data-dir DIR]`. The file wanted.json in data/_state means that recording is wanted. It is
there from the start to a clean stop, so after a power cut or a reboot it is still there, and resume() goes on from it. Whoever stops the
recording removes it: then the recorder is not started again, however it ends. See docs/STATUS.md.
"""
import json
import logging
import os
import signal
import subprocess
import sys
import time
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path

from .cli import keep_awake, remove, take_lock
from .codes import ExitCode, State
from .config import DATA_DIR, PAIRS_DEFAULT, PAIRS_MAX, RESTART_MAX_S, RESTART_MIN_S, RESTART_RESET_S, ROOT

log = logging.getLogger(__name__)

RECORDER = (sys.executable, "-m", "recorder")
CHECK_S = 0.5


def load(path: Path) -> dict | None:
    """The contents of a JSON file: None if there is no such file, {} if it cannot be read or is damaged."""
    try:
        value = json.loads(path.read_bytes())
    except FileNotFoundError:
        return None
    except (OSError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def save(path: Path, value: dict) -> None:
    tmp = path.with_suffix(".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(value, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def recorder_running(state_dir: Path) -> bool:
    lock = take_lock(state_dir / "lock")
    if lock:
        lock.close()
    return lock is None


def hopeless(state_dir: Path, code: int) -> bool:
    """Whether the next start would end the same way. That the folder is taken is worth checking: it may have been the previous run, not
    quite gone yet."""
    return code in (ExitCode.USAGE, ExitCode.NO_LIBRARY) or code == ExitCode.ALREADY_RUNNING and recorder_running(state_dir)


def finished(state_dir: Path, code: int) -> bool:
    """Whether the recorder has come to its own end. The exit code alone does not prove it: Windows may end a process with 0 when it
    shuts down, and that recording has to be resumed. A recorder that stops by itself leaves its final state on disk."""
    state = (load(state_dir / "status.json") or {}).get("state")
    return code in (ExitCode.OK, ExitCode.INCOMPLETE) and state in (State.STOPPED, State.DISK, State.ERROR)


def stop_requested(state_dir: Path) -> bool:
    if load(state_dir / "wanted.json") is None:
        return True
    try:                                            # a request the last run did not live to carry out
        return (state_dir / "stop").read_text() == (load(state_dir / "status.json") or {}).get("run_id")
    except (OSError, ValueError):
        return False


def start(count: int, data: Path, restarted: str | None) -> subprocess.Popen | None:
    why = ["--restarted", restarted] if restarted else []
    try:
        return subprocess.Popen([*RECORDER, str(count), "--data-dir", str(data), *why], cwd=ROOT)
    except OSError:                                 # short of memory, for example
        log.exception("cannot start the recorder")
        return None


def watch(count: int, data: Path, interrupted: list) -> int:
    """Run the recorder again and again until it ends for good. -> the exit code."""
    state_dir = data / "_state"
    restarted, attempt, pause, first = None, 0, RESTART_MIN_S, ""
    while True:
        began, child = time.monotonic(), start(count, data, restarted)
        while child and child.poll() is None:
            time.sleep(CHECK_S)
        code = child.returncode if child else ExitCode.CRASH
        if hopeless(state_dir, code) or finished(state_dir, code):
            return code
        if time.monotonic() - began >= RESTART_RESET_S:
            attempt, pause = 0, RESTART_MIN_S
        attempt += 1
        restarted = f"exit code {code} at {datetime.fromtimestamp(time.time(), UTC):%Y-%m-%d %H:%M:%S} UTC, attempt {attempt}"
        if attempt == 1:
            first = restarted.removesuffix(", attempt 1")
        else:                                       # runs that were too short have not saved what they knew, so the last one tells it all
            restarted += f", the first in a row: {first}"
        log.warning("the recorder has died (%s), starting it again in %d s", restarted, pause)
        with suppress(OSError):                     # the window will not show it, nothing more
            save(state_dir / "restart.json", {"exit_code": code, "attempt": attempt, "next_ms": round((time.time() + pause) * 1000)})
        until = time.monotonic() + pause
        while not (stop := interrupted or stop_requested(state_dir)) and time.monotonic() < until:
            time.sleep(CHECK_S)
        if stop:
            return ExitCode.OK
        pause = min(pause * 2, RESTART_MAX_S)


def supervise(count: int, data: Path) -> int:
    state_dir = data / "_state"
    lock = take_lock(state_dir / "supervisor.lock")
    if lock is None or recorder_running(state_dir):             # a recorder may be running without a supervisor
        log.error("another recorder is already writing to %s", data)
        return ExitCode.ALREADY_RUNNING
    for name in ("stop", "status.json", "restart.json"):        # left over from the previous run: not to be taken for the news of this one
        remove(state_dir / name)
    if load(state_dir / "wanted.json") != {"count": count}:
        save(state_dir / "wanted.json", {"count": count})
    keep_awake()                                                # between two runs of the recorder as well
    interrupted = []                                            # Ctrl+C reaches the recorder too, and it stops by itself
    previous = signal.signal(signal.SIGINT, lambda *_: interrupted.append(True))
    try:
        code = watch(count, data, interrupted)
    finally:
        signal.signal(signal.SIGINT, previous)
    remove(state_dir / "restart.json")
    if code != ExitCode.NO_LIBRARY:                             # recording is wanted all the same: once it is installed, resume() goes on
        remove(state_dir / "wanted.json")
    return code


def resume(data: Path = DATA_DIR) -> int:
    """Go on with the recording that was cut off, if there is one and nobody is at it already."""
    state_dir = data / "_state"
    if stop_requested(state_dir) or finished(state_dir, ExitCode.OK):       # wanted.json may outlive a stop if it could not be removed
        return ExitCode.OK
    count = (load(state_dir / "wanted.json") or {}).get("count")
    return supervise(count if isinstance(count, int) and 1 <= count <= PAIRS_MAX else PAIRS_DEFAULT, data)

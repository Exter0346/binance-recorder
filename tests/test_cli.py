"""The process: its command line, exit codes, lock, crash reports and the files through which it is controlled."""
import json
import os
import subprocess
import sys
import time

import psutil
import pytest
from harness import ROOT

from recorder import cli
from recorder.codes import ExitCode
from recorder.config import DATA_DIR

# The program as it is, except that it cannot reach the network whatever happens
OFFLINE = """
import socket
from recorder import cli, engine
from recorder.sources import base

def no_network(*_):
    raise socket.gaierror(11001, "getaddrinfo failed")

base.fetch, engine.STOP_FREE_GB = no_network, 0
"""


def start(*args) -> subprocess.Popen:
    return subprocess.Popen([sys.executable, *map(str, args)], cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def finish(process: subprocess.Popen) -> tuple[int, str, str]:
    try:
        out, err = process.communicate(timeout=30)
        return process.returncode, out, err
    finally:
        process.kill()


# ---------------------------------------------------------------------------------------------------- command line
def test_help():
    code, out, _ = finish(start("-m", "recorder", "--help"))
    assert code == ExitCode.OK
    assert "--data-dir" in out
    assert "1 to 150" in out


@pytest.mark.parametrize("count", ["0", "151", "-1", "1.5", "ten", "٣x", ""])
def test_impossible_number_of_pairs_is_refused(count, capsys):
    with pytest.raises(SystemExit) as stop:
        cli.parse_args([count])
    assert stop.value.code == ExitCode.USAGE
    assert "usage:" in capsys.readouterr().err


def test_arguments(tmp_path):
    args = cli.parse_args([])
    assert (args.count, args.data_dir) == (80, DATA_DIR)
    args = cli.parse_args(["150", "--data-dir", str(tmp_path)])
    assert (args.count, args.data_dir) == (150, tmp_path)


def test_codes_and_config_load_without_the_heavy_libraries():
    """The window imports them and must not wait for pyarrow."""
    code, out, _ = finish(start("-c", "import sys, recorder.codes, recorder.config; print({'pyarrow', 'numpy', 'websockets'} & sys.modules.keys())"))
    assert (code, out.strip()) == (0, "set()")


# ---------------------------------------------------------------------------------------------------- one recorder per folder
def test_second_recorder_in_the_same_folder_gives_up_and_touches_nothing(tmp_path):
    state = tmp_path / "_state"
    state.mkdir()
    (state / "status.json").write_text("of the first one")
    lock = cli.take_lock(state / "lock")
    assert lock
    try:
        code, _, err = finish(start("-c", OFFLINE + "cli.main()", "1", "--data-dir", tmp_path))
    finally:
        lock.close()
    assert code == ExitCode.ALREADY_RUNNING
    assert "already writing" in err
    assert (state / "status.json").read_text() == "of the first one"


# ---------------------------------------------------------------------------------------------------- a whole life
def test_process_is_watched_and_stopped_through_its_files(tmp_path):
    """docs/STATUS.md from the side of the controlling program."""
    state = tmp_path / "_state"
    state.mkdir()
    (state / "stop").write_text("the previous run")
    (state / "status.json").write_text('{"state": "stopped"}')

    def status() -> dict:
        try:
            return json.loads((state / "status.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):                   # not there yet or being replaced
            return {}

    process = start("-c", OFFLINE + "cli.main()", "5", "--data-dir", tmp_path)
    try:
        until = time.monotonic() + 30
        while not status().get("error"):
            assert process.poll() is None
            assert time.monotonic() < until
            time.sleep(0.05)
        now = status()
        assert (now["state"], now["count"], now["error"]["code"]) == ("starting", 5, "NO_INTERNET")
        assert psutil.Process(now["pid"]).create_time() == pytest.approx(now["started"], abs=0.001)
        with pytest.raises(PermissionError):
            (state / "lock").read_bytes()
        (state / "stop").write_text(now["run_id"])
        assert process.wait(30) == ExitCode.OK
    finally:
        finish(process)
    assert (status()["state"], status()["reason"]) == ("stopped", {"code": "STOP_REQUESTED"})
    assert (state / "lock").read_bytes() == b"1"
    assert not (state / "crash.txt").exists()
    assert list((tmp_path / "events").rglob("seg_*.parquet")), "the journal is saved even if nothing else has happened"


# ---------------------------------------------------------------------------------------------------- crashes
def test_crash_leaves_a_report_and_its_exit_code(tmp_path):
    code, _, err = finish(start("-c", OFFLINE + "engine.Recorder.run = lambda self: 1 / 0\ncli.main()", "1", "--data-dir", tmp_path))
    assert code == ExitCode.CRASH
    assert "ZeroDivisionError" in (tmp_path / "_state" / "crash.txt").read_text(encoding="utf-8")
    assert "ZeroDivisionError" in err


def test_reports_of_the_latest_five_crashes_are_kept(tmp_path):
    cli.set_crash_aside(tmp_path)                       # nothing to do and nothing to complain about
    for i in range(7):
        (tmp_path / "crash.txt").write_text(f"crash {i}")
        os.utime(tmp_path / "crash.txt", (1_767_225_595 + i, 1_767_225_595 + i))
        cli.set_crash_aside(tmp_path)
    assert {p.name: p.read_text() for p in tmp_path.iterdir()} == {
        "crash_20251231T235957.txt": "crash 2", "crash_20251231T235958.txt": "crash 3", "crash_20251231T235959.txt": "crash 4",
        "crash_20260101T000000.txt": "crash 5", "crash_20260101T000001.txt": "crash 6"}

"""The supervisor: when the recorder is started again and when it is not, how long it waits, and what survives a power cut.

Most of it runs on invented recorders and an invented clock. The last test is the whole thing with real processes.
"""
import ctypes
import json
import os
import signal
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import psutil
import pytest
from test_cli import OFFLINE, finish, start

import reader
from recorder import cli, supervisor
from recorder.codes import ExitCode

KILLED = 15
WALL = 1_798_389_000                    # 2026-12-27 16:30:00 UTC


class PowerCut(BaseException):
    """Nothing in the program gets a chance to react to it."""


class World:
    """Recorders that live as long as they are told to: lives are (seconds, exit code, the last state in status.json). A state of None: it
    died before it could touch anything."""

    def __init__(self, state_dir: Path):
        self.state_dir, self.now, self.lives, self.plans = state_dir, 0.0, [], []
        self.starts: list[tuple[float, list[str]]] = []
        self.seen: list[dict | None] = []       # wanted.json at every start
        self.awake: list[int] = []              # how many times it had been started when the PC was told not to sleep

    def at(self, when: float, action) -> None:
        self.plans.append((when, action))

    def sleep(self, seconds: float) -> None:
        self.now += seconds
        for plan in [p for p in self.plans if p[0] <= self.now]:
            self.plans.remove(plan)
            plan[1]()

    def popen(self, command, cwd):
        assert cwd == supervisor.ROOT
        assert self.lives, "it was not to be started again"
        life = self.lives.pop(0)
        if life is None:
            raise OSError(1455, "The paging file is too small for this operation to complete")
        seconds, code, state = life
        self.starts.append((self.now, list(command)))
        self.seen.append(supervisor.load(self.state_dir / "wanted.json"))
        if state:
            for name in ("stop", "status.json", "restart.json"):
                (self.state_dir / name).unlink(missing_ok=True)
            (self.state_dir / "status.json").write_text(json.dumps({"run_id": f"run {len(self.starts)}", "state": state}))
        dies = self.now + seconds

        def poll():
            child.returncode = code if self.now >= dies else None
            return child.returncode
        child = SimpleNamespace(poll=poll, returncode=None)
        return child

    def pauses(self) -> list[float]:
        """Between the death of a recorder and the next start; every one lives for a second here."""
        return [b - a - 1 for (a, _), (b, _) in zip(self.starts, self.starts[1:])]

    def why(self) -> list[str | None]:
        return [c[c.index("--restarted") + 1] if "--restarted" in c else None for _, c in self.starts]

    def files(self) -> set[str]:
        return {p.name for p in self.state_dir.iterdir()} & {"wanted.json", "restart.json"}


@pytest.fixture
def world(data, monkeypatch) -> World:
    world = World(data / "_state")
    monkeypatch.setattr(supervisor, "time", SimpleNamespace(monotonic=lambda: world.now, time=lambda: WALL + world.now, sleep=world.sleep))
    monkeypatch.setattr(supervisor.subprocess, "Popen", world.popen)
    monkeypatch.setattr(supervisor, "keep_awake", lambda: world.awake.append(len(world.starts)))
    return world


CRASH, STOPPED = (1, ExitCode.CRASH, "recording"), (1, ExitCode.OK, "stopped")


# ---------------------------------------------------------------------------------------------------- the end
@pytest.mark.parametrize("life", [(30, ExitCode.OK, "stopped"), (30, ExitCode.OK, "disk"), (30, ExitCode.INCOMPLETE, "error")])
def test_recorder_that_has_stopped_by_itself_is_not_started_again(world, data, life):
    world.lives = [life]
    assert supervisor.supervise(5, data) == life[1]
    assert world.starts == [(0, [sys.executable, "-m", "recorder", "5", "--data-dir", str(data)])]
    assert world.seen == [{"count": 5}]
    assert not world.files()


@pytest.mark.parametrize("code", [ExitCode.USAGE, ExitCode.ALREADY_RUNNING, ExitCode.NO_LIBRARY])
def test_recorder_that_cannot_work_is_not_started_again(world, data, code):
    locks = []
    if code == ExitCode.ALREADY_RUNNING:                # somebody has started a recorder by hand
        world.at(0.5, lambda: locks.append(cli.take_lock(data / "_state" / "lock")))
    world.lives = [(1, code, None)]
    assert supervisor.supervise(5, data) == code
    assert world.files() == ({"wanted.json"} if code == ExitCode.NO_LIBRARY else set())
    for lock in locks:
        lock.close()


def test_recording_goes_on_once_the_missing_library_is_installed(world, data):
    world.lives = [(1, ExitCode.NO_LIBRARY, None)]
    supervisor.supervise(5, data)
    for _ in range(2):                                  # logged on again, and it is still missing
        world.lives = [(1, ExitCode.NO_LIBRARY, None)]
        assert supervisor.resume(data) == ExitCode.NO_LIBRARY
    world.lives = [STOPPED]
    assert supervisor.resume(data) == ExitCode.OK
    assert world.starts[-1][1][3] == "5"
    assert not world.files()


def test_folder_that_was_taken_only_for_a_moment_is_tried_again(world, data):
    """The previous run was not quite gone yet."""
    world.lives = [CRASH, (1, ExitCode.ALREADY_RUNNING, None), STOPPED]
    assert supervisor.supervise(5, data) == ExitCode.OK
    assert len(world.starts) == 3


def test_files_of_the_previous_recording_do_not_look_like_a_stop(world, data):
    """It ended with a stop on request, and the recorder started now dies before it can remove the traces of that."""
    (data / "_state" / "status.json").write_text('{"run_id": "old", "state": "stopped"}')
    (data / "_state" / "stop").write_text("old")
    world.lives = [(1, ExitCode.OK, None), (1, ExitCode.CRASH, None), STOPPED]
    assert supervisor.supervise(5, data) == ExitCode.OK
    assert len(world.starts) == 3


# ---------------------------------------------------------------------------------------------------- starting again
@pytest.mark.parametrize("code", [ExitCode.CRASH, KILLED, 0xC0000005, ExitCode.OK])
def test_recorder_that_died_is_started_again(world, data, code):
    """Even with exit code 0: that is how Windows may end a process when it shuts down. The status shows that it was at work."""
    world.lives = [(1, code, "recording"), STOPPED]
    told = []
    world.at(3, lambda: told.append(supervisor.load(data / "_state" / "restart.json")))
    assert supervisor.supervise(5, data) == ExitCode.OK
    assert told == [{"exit_code": code, "attempt": 1, "next_ms": (WALL + 6) * 1000}]
    assert world.why() == [None, f"exit code {int(code)} at 2026-12-27 16:30:01 UTC, attempt 1"]
    assert world.seen == [{"count": 5}] * 2
    assert world.awake == [0], "the PC must not fall asleep between two runs either"
    assert not world.files()


def test_every_restart_tells_when_the_first_death_in_a_row_was(world, data):
    """The runs in between were too short to save anything: without it the journal would show a gap that begins with the last death."""
    world.lives = [CRASH, (1, KILLED, "recording"), CRASH, (600, ExitCode.CRASH, "recording"), STOPPED]
    supervisor.supervise(5, data)
    first = "the first in a row: exit code 1 at 2026-12-27 16:30:01 UTC"
    assert world.why() == [
        None, "exit code 1 at 2026-12-27 16:30:01 UTC, attempt 1", f"exit code 15 at 2026-12-27 16:30:07 UTC, attempt 2, {first}",
        f"exit code 1 at 2026-12-27 16:30:18 UTC, attempt 3, {first}", "exit code 1 at 2026-12-27 16:40:38 UTC, attempt 1"]


def test_pauses_grow_up_to_a_minute_and_it_never_gives_up(world, data):
    world.lives = [CRASH] * 40 + [STOPPED]
    supervisor.supervise(5, data)
    assert world.pauses() == [5, 10, 20, 40] + [60] * 36
    assert "attempt 40, " in world.why()[-1]


@pytest.mark.parametrize("seconds, pause, attempt", [(599, 20, 3), (600, 5, 1)])
def test_ten_minutes_of_work_make_the_pause_short_again(world, data, seconds, pause, attempt):
    world.lives = [CRASH, CRASH, (seconds, ExitCode.CRASH, "recording"), STOPPED]
    supervisor.supervise(5, data)
    assert world.starts[3][0] - world.starts[2][0] - seconds == pause
    assert f"attempt {attempt}" in world.why()[3]


def test_windows_refusing_to_start_a_process_is_no_reason_to_give_up(world, data):
    world.lives = [None, None, STOPPED]
    assert supervisor.supervise(5, data) == ExitCode.OK
    assert world.starts[0][0] == 15
    assert world.why()[0].startswith("exit code 1 at")


# ---------------------------------------------------------------------------------------------------- Stop while the recorder is down
@pytest.mark.parametrize("how", ["wanted.json removed", "stop file", "Ctrl+C"])
def test_stop_during_the_pause(world, data, how):
    state = data / "_state"
    stop = {"wanted.json removed": (state / "wanted.json").unlink, "stop file": lambda: (state / "stop").write_text("run 4"),
            "Ctrl+C": lambda: signal.raise_signal(signal.SIGINT)}[how]
    before = signal.getsignal(signal.SIGINT)
    world.lives = [CRASH] * 4
    world.at(50, stop)                                  # the fourth one died at 39 and the pause is 40 s
    assert supervisor.supervise(5, data) == ExitCode.OK
    assert len(world.starts) == 4
    assert world.now < 52
    assert not world.files()
    assert signal.getsignal(signal.SIGINT) == before


def test_request_to_an_earlier_run_does_not_count(world, data):
    world.lives = [CRASH, CRASH, STOPPED]
    world.at(8, lambda: (data / "_state" / "stop").write_text("run 1"))
    supervisor.supervise(5, data)
    assert len(world.starts) == 3


def test_wanted_json_in_use_by_another_program_is_not_a_stop(world, data):
    """An antivirus, a backup. The supervisor cannot read it, but it is there."""
    held = []
    world.lives = [CRASH, STOPPED]
    world.at(0.5, lambda: held.append(cli.take_lock(data / "_state" / "wanted.json")))
    world.at(6.5, lambda: held.pop().close())
    assert supervisor.supervise(5, data) == ExitCode.OK
    assert world.seen == [{"count": 5}, {}]


@pytest.mark.parametrize("request_", ["wanted.json", "stop"])
def test_recorder_that_died_while_stopping_is_not_started_again(world, data, request_):
    state = data / "_state"
    world.lives = [(30, KILLED, "stopping")]
    world.at(20, (state / "wanted.json").unlink if request_ == "wanted.json" else lambda: (state / "stop").write_text("run 1"))
    assert supervisor.supervise(5, data) == ExitCode.OK
    assert world.now == 30


# ---------------------------------------------------------------------------------------------------- one per folder
@pytest.mark.parametrize("name", ["supervisor.lock", "lock"])
def test_folder_that_is_being_recorded_is_left_alone(world, data, name):
    """By another supervisor, or by a recorder that runs without one."""
    state = data / "_state"
    for file in ("wanted.json", "status.json", "stop", "restart.json"):
        (state / file).write_text('{"count": 7}')
    with cli.take_lock(state / name):
        assert supervisor.supervise(5, data) == ExitCode.ALREADY_RUNNING
        assert supervisor.resume(data) == ExitCode.ALREADY_RUNNING
    assert {(state / file).read_text() for file in ("wanted.json", "status.json", "stop", "restart.json")} == {'{"count": 7}'}
    assert not world.starts


# ---------------------------------------------------------------------------------------------------- after a reboot
@pytest.mark.parametrize("when", [10, 32])
def test_power_cut_and_resume(world, data, when):
    """While the recorder is at work, and while it is down."""
    def cut():
        raise PowerCut
    world.lives = [(30, ExitCode.CRASH, "recording")]
    world.at(when, cut)
    with pytest.raises(PowerCut):
        supervisor.supervise(5, data)
    assert "wanted.json" in world.files()
    world.lives = [STOPPED]
    assert supervisor.resume(data) == ExitCode.OK
    assert world.starts[-1][1][3] == "5"
    assert world.why() == [None, None]
    assert not world.files()


@pytest.mark.parametrize("state, stop", [("stopped", "run 1"), ("stopped", "an earlier run"), ("disk", ""), ("error", "run 1"),
                                         ("stopping", "run 1")])
def test_recording_that_was_stopped_is_not_resumed_whatever_is_left_of_it(world, data, state, stop):
    """Another program held wanted.json all the time, so nobody could remove it."""
    for name, text in {"wanted.json": '{"count": 5}', "status.json": json.dumps({"run_id": "run 1", "state": state}), "stop": stop}.items():
        (data / "_state" / name).write_text(text)
    assert supervisor.resume(data) == ExitCode.OK
    assert not world.starts


def test_nothing_to_resume(world, data, tmp_path):
    assert supervisor.resume(data) == ExitCode.OK
    assert supervisor.resume(tmp_path / "never used") == ExitCode.OK
    assert not (tmp_path / "never used").exists()
    assert not list((data / "_state").iterdir())


@pytest.mark.parametrize("text", ["", "\0\0\0", "[]", '{"count": 0}', '{"count": "5"}'])
def test_damaged_file_still_means_that_recording_is_wanted(world, data, text):
    (data / "_state" / "wanted.json").write_text(text)
    world.lives = [STOPPED]
    supervisor.resume(data)
    assert world.starts[0][1][3] == "80"


# ---------------------------------------------------------------------------------------------------- real processes
def test_pc_does_not_go_to_sleep():
    """Windows tells what this thread has asked for when it takes the request back."""
    cli.keep_awake()
    assert ctypes.windll.kernel32.SetThreadExecutionState(cli.ES_CONTINUOUS) & cli.ES_SYSTEM_REQUIRED


def test_supervisor_does_without_the_heavy_libraries():
    code, out, _ = finish(start("-c", "import sys, recorder.supervisor; print({'pyarrow', 'numpy', 'websockets'} & sys.modules.keys())"))
    assert (code, out.strip()) == (0, "set()")


def test_missing_library_has_an_exit_code_of_its_own(tmp_path):
    script = "import sys; sys.modules['pyarrow'] = None\nfrom recorder import cli; cli.main()"
    code, _, err = finish(start("-c", script, "1", "--data-dir", tmp_path))
    assert code == ExitCode.NO_LIBRARY
    assert "pyarrow" in err
    assert not list(tmp_path.iterdir())


def test_killed_recorder_comes_back_and_stops_on_request(tmp_path):
    state = tmp_path / "_state"
    script = f"""{OFFLINE}
import sys
from recorder import supervisor
supervisor.RECORDER, supervisor.RESTART_MIN_S = (sys.executable, "-c", {OFFLINE + "cli.main()"!r}), 1
cli.main()
"""

    def status(other_than: str = "") -> dict:
        """Of a run that is at work."""
        until = time.monotonic() + 30
        while True:
            now = supervisor.load(state / "status.json") or {}
            if now.get("run_id", other_than) != other_than:
                return now
            assert process.poll() is None
            assert time.monotonic() < until
            time.sleep(0.05)

    began = datetime.now(UTC)
    process = subprocess.Popen([sys.executable, "-c", script, "--supervise", "5", "--data-dir", str(tmp_path)], cwd=supervisor.ROOT)
    try:
        first = status()
        assert (first["count"], supervisor.load(state / "wanted.json")) == (5, {"count": 5})
        child = psutil.Process(first["pid"])
        assert child.nice() == psutil.Process().nice(), "the recorder does not make way for other programs"
        with pytest.raises(PermissionError):
            (state / "supervisor.lock").read_bytes()
        child.kill()
        second = status(other_than=first["run_id"])
        assert not (state / "restart.json").exists()
        (state / "stop").write_text(second["run_id"])
        assert process.wait(30) == ExitCode.OK
    finally:
        for p in [*psutil.Process(process.pid).children(recursive=True), process] if process.poll() is None else []:
            p.kill()
    assert not psutil.pid_exists(second["pid"])
    assert supervisor.load(state / "status.json")["state"] == "stopped"
    assert not {"wanted.json", "restart.json"} & set(os.listdir(state))
    assert (state / "supervisor.lock").read_bytes() == b"1"
    events = reader.load_events(began - timedelta(hours=1), datetime.now(UTC) + timedelta(hours=1), tmp_path)
    assert "RESTART" in events["kind"].tolist()
    detail, = events.loc[events["kind"] == "RESTART", "detail"]
    assert detail.startswith(f"exit code {KILLED} at 20")
    assert detail.endswith("UTC, attempt 1, no crash report")

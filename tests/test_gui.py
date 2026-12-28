"""The decisions of the window, without the window: what it makes of the files in _state, and what its buttons do to them."""
import json
import os
import subprocess
import sys
import time
import winreg
from contextlib import nullcontext
from importlib.machinery import SourceFileLoader
from importlib.util import module_from_spec, spec_from_loader
from typing import ClassVar
from unittest.mock import MagicMock

import psutil
import pytest
from harness import ROOT

import autostart
from gui_i18n import LANGUAGES, Translator
from recorder import cli
from recorder.codes import STATUS_FORMAT

loader = SourceFileLoader("gui", str(ROOT / "gui.pyw"))
gui = module_from_spec(spec_from_loader("gui", loader))
loader.exec_module(gui)


@pytest.fixture
def state(data, monkeypatch):
    state = data / "_state"
    for name, value in {"STATE": state, "CRASH": state / "crash.txt", "WANTED": state / "wanted.json"}.items():
        monkeypatch.setattr(gui, name, value)
    return state


@pytest.fixture
def app(state):
    """The window as far as it decides anything: nothing is drawn."""
    app = object.__new__(gui.App)
    app.watcher, app.tr, app.process, app.message = gui.Watcher(0), Translator("en"), None, None
    app.launched, app.previous, app.stop_since, app.stop_sent, app.stop_error, app.was_running = 0.0, None, None, None, "", False

    def look():
        app.watcher.look()
        return app.view()
    app.look = look
    return app


def recorder_wrote(state, run_id="run 1", now="recording", **fields):
    (state / "status.json").write_text(json.dumps(dict(
        format=STATUS_FORMAT, run_id=run_id, state=now, seq=1, started=1.0, offline_s=0, disk_bad=False, problems=[], pairs_alive=5,
        pairs_live=5, pairs_first=0, pairs_synced=5, error=None, reason=None) | fields))


def supervisor_waits(state):
    (state / "restart.json").write_text(json.dumps({"exit_code": 1, "attempt": 2, "next_ms": round((time.time() + 20) * 1000)}))


# ---------------------------------------------------------------------------------------------------- is anything running
def test_recorder_at_work_with_and_without_a_supervisor(app, state):
    recorder_wrote(state)
    assert app.look()[:2] == ("off", "Recording was interrupted")
    with cli.take_lock(state / "lock"):
        assert app.look()[:2] == ("on", "Recording")
        with cli.take_lock(state / "supervisor.lock"):
            assert app.look()[:2] == ("on", "Recording")


@pytest.mark.parametrize("language", LANGUAGES)
def test_recorder_that_is_down_for_a_moment_is_neither_dead_nor_stopped(app, state, language):
    app.tr = Translator(language)
    recorder_wrote(state)
    (state / "crash.txt").write_text("Traceback")
    with cli.take_lock(state / "supervisor.lock"):
        supervisor_waits(state)
        kind, title, _, hint = app.look()
        assert (kind, title) == ("on", {"ru": "Перезапускаю после сбоя", "en": "Restarting after a failure"}[language])
        assert "1" in hint
        assert "20" in hint
        assert app.crashed(), "the report can be opened meanwhile"
        app.watcher.changed -= 1000
        assert app.look()[0] == "on", "a pause is not silence"
        (state / "status.json").unlink()                        # the recorder is coming up: it removes these two first
        (state / "restart.json").unlink()
        assert app.look()[1] == app.tr("starting")
        recorder_wrote(state, "run 2")
        assert app.look()[1] == app.tr("recording")
        assert not app.crashed()


@pytest.mark.parametrize("now", ["stopping", "disk"])
def test_recorder_that_died_on_its_way_out_does_not_look_as_if_it_were_stopping(app, state, now):
    recorder_wrote(state, now=now)
    with cli.take_lock(state / "supervisor.lock"):
        supervisor_waits(state)
        assert app.look()[:2] == ("on", "Restarting after a failure")


def test_pause_that_the_power_cut_ended_is_not_shown_after_it(app, state):
    recorder_wrote(state)
    supervisor_waits(state)
    assert app.look()[:2] == ("off", "Recording was interrupted")


# ---------------------------------------------------------------------------------------------------- the buttons
def test_start_runs_the_recorder_under_the_supervisor(app, state, monkeypatch):
    calls = []
    monkeypatch.setattr(subprocess, "Popen", lambda command, **options: calls.append((command[1:], options)))
    app.count = type("Count", (), {"get": lambda _: "20"})()
    app.start()
    outlives_the_window = subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP
    assert calls == [(["-m", "recorder", "--supervise", "20"], {"cwd": ROOT, "creationflags": outlives_the_window})]


@pytest.mark.parametrize("waiting", [False, True])
def test_stop_reaches_both_the_recorder_and_its_supervisor(app, state, waiting):
    recorder_wrote(state)
    (state / "wanted.json").write_text('{"count": 5}')
    with cli.take_lock(state / "supervisor.lock"):
        if waiting:
            supervisor_waits(state)
        app.look()
        app.stop()
        assert app.look()[:2] == ("wait", "Stopping…")
        assert (state / "stop").read_text() == "run 1"
        assert not (state / "wanted.json").exists()
        recorder_wrote(state, "run 2")                          # it was being started at that very moment
        app.look()
        assert (state / "stop").read_text() == "run 2"
    recorder_wrote(state, "run 2", "stopped")
    assert app.look()[:2] == ("off", "Stopped")


def test_stop_reaches_the_recorder_even_if_wanted_json_is_busy(app, state):
    recorder_wrote(state)
    (state / "wanted.json").write_text('{"count": 5}')
    with cli.take_lock(state / "supervisor.lock"), open(state / "wanted.json") as busy:     # Windows does not delete it meanwhile
        app.look()
        app.stop()
        assert "Cannot" not in app.look()[3]
        assert (state / "stop").read_text() == "run 1"
        assert (state / "wanted.json").exists()
        busy.close()
        app.look()
        assert not (state / "wanted.json").exists(), "it is tried again"


def test_stop_file_that_cannot_be_written_is_repeated_and_the_supervisor_knows_at_once(app, state):
    recorder_wrote(state)
    (state / "wanted.json").write_text('{"count": 5}')
    (state / "stop").mkdir()                                    # whatever the reason, it cannot be written
    with cli.take_lock(state / "supervisor.lock"):
        app.look()
        app.stop()
        assert "Cannot pass on the Stop command" in app.look()[3]
        assert not (state / "wanted.json").exists()
        (state / "stop").rmdir()
        assert "Cannot" not in app.look()[3]
        assert (state / "stop").read_text() == "run 1"


class Process:
    """Instead of psutil.Process: 100 is the supervisor, 101 the recorder. Notes who is killed, and whether recording was wanted then."""
    killed: ClassVar[list] = []

    def __init__(self, pid):
        self.pid = pid

    def create_time(self):
        return 1.0

    def cmdline(self):
        return ["pythonw.exe", "-m", "recorder", "5"]

    def children(self, recursive):
        return [Process(101)] if self.pid == 100 else []

    def kill(self):
        self.killed.append((self.pid, gui.WANTED.exists()))


@pytest.mark.parametrize("reported, killed", [(True, [101]), (False, [100, 101])])
def test_hung_recorder_that_is_terminated_does_not_come_back(app, state, monkeypatch, reported, killed):
    """It hangs while it is stopping by itself, or has not said a word since it was started from this window."""
    monkeypatch.setattr(psutil, "Process", Process)
    monkeypatch.setattr(Process, "killed", [])
    (state / "wanted.json").write_text('{"count": 5}')
    if reported:
        recorder_wrote(state, now="stopping", pid=101)
    else:
        app.process = type("Popen", (), {"pid": 100, "poll": lambda _: None})()
        app.stop()
    with cli.take_lock(state / "supervisor.lock"), cli.take_lock(state / "lock"):
        app.look()
        app.watcher.changed -= 1000
        app.kind = app.look()[0]
        assert app.kind == "hung"
        app.kill()
    assert Process.killed == [(pid, False) for pid in killed]
    assert app.message == ("killed", {})


# ---------------------------------------------------------------------------------------------------- Resume after reboot
@pytest.fixture
def registry(monkeypatch):
    """A key of our own instead of the one Windows reads at logon."""
    key = rf"Software\BinanceRecorderTest-{os.getpid()}"
    monkeypatch.setattr(autostart, "KEY", key)
    yield key
    try:
        winreg.DeleteKey(winreg.HKEY_CURRENT_USER, key)
    except FileNotFoundError:
        pass


def test_box_is_kept_in_the_registry(registry):
    assert not autostart.enabled(), "even the key is not there"
    autostart.enable(False)
    autostart.enable(True)
    autostart.enable(True)
    assert autostart.enabled()
    with winreg.OpenKey(winreg.HKEY_CURRENT_USER, registry) as key:
        name, command, kind = winreg.EnumValue(key, 0)
        assert winreg.QueryInfoKey(key)[1] == 1
    assert (name, kind) == (autostart.name(), winreg.REG_SZ)
    assert command == f'"{os.path.dirname(sys.executable)}\\pythonw.exe" "{ROOT}\\resume.pyw"'
    assert (ROOT / "resume.pyw").exists()
    autostart.enable(False)
    assert not autostart.enabled()


def test_two_folders_with_the_program_do_not_share_a_value(registry, monkeypatch, tmp_path):
    autostart.enable(True)
    with monkeypatch.context() as m:
        m.setattr(autostart, "ROOT", tmp_path)
        assert not autostart.enabled()
        autostart.enable(True)
        autostart.enable(False)
    assert autostart.enabled()


OTHER_PYTHON = f'"C:\\Old Python\\pythonw.exe" "{ROOT}\\resume.pyw"'


@pytest.mark.parametrize("value, on", [(None, False), ("", False), (OTHER_PYTHON, False), (7, False), (autostart.command(), True),
                                       (autostart.command().upper(), True)])
def test_box_is_ticked_only_if_windows_would_run_the_right_thing(app, registry, value, on):
    if value is not None:
        with winreg.CreateKey(winreg.HKEY_CURRENT_USER, registry) as key:
            winreg.SetValueEx(key, autostart.name(), 0, winreg.REG_DWORD if value == 7 else winreg.REG_SZ, value)
    app.root, app.dpi, app.quit_after, app.timer_id, app.show_values = MagicMock(), 96, False, None, lambda: None
    app.window_dpi, app.image, app.put = lambda: 96, lambda *_: None, lambda *_, **__: None
    app.title = app.dot = app.hint = None
    app.crash_row, app.button, app.resume = MagicMock(), MagicMock(), MagicMock()
    app.refresh()
    assert app.resume.set.call_args.args[0] == ("✓" if on else "")
    autostart.enable(False)
    with winreg.OpenKey(winreg.HKEY_CURRENT_USER, registry) as key:
        assert winreg.QueryInfoKey(key)[1] == 0, "the value is removed whatever it is"


def test_box_changes_with_a_click(app, registry):
    app.refresh = lambda: None
    app.toggle_resume()
    assert autostart.enabled()
    app.toggle_resume()
    assert not autostart.enabled()


@pytest.mark.parametrize("running, stays", [(None, False), ("supervisor.lock", True), ("lock", True)])
def test_ticking_the_box_does_not_bring_back_a_recording_cut_off_long_ago(app, state, registry, running, stays):
    app.refresh = lambda: None
    (state / "wanted.json").write_text('{"count": 5}')
    with cli.take_lock(state / running) if running else nullcontext():
        app.toggle_resume()
    assert autostart.enabled()
    assert (state / "wanted.json").exists() == stays


def test_unticking_the_box_leaves_the_recording_alone(app, state, registry):
    app.refresh = lambda: None
    autostart.enable(True)
    (state / "wanted.json").write_text('{"count": 5}')
    app.toggle_resume()
    assert not autostart.enabled()
    assert (state / "wanted.json").exists()

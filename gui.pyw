"""The recorder window: the Start/Stop button and the state of the recording.

The recording itself is a separate process, `python -m recorder`, under a supervisor that starts it again if it dies, so the window can
be closed and opened at any time. They talk through the files in data/_state, see docs/STATUS.md. All texts are in gui_i18n.py.
"""
import ctypes
import json
import os
import shutil
import subprocess
import sys
import threading
import time
import tkinter as tk
import traceback
from collections.abc import Callable
from contextlib import suppress
from datetime import datetime
from pathlib import Path

import autostart
from gui_i18n import LANGUAGES, Translator, default_language
from recorded_time import CACHE, HISTORY, Interval, Recording, earlier, minute_at, minutes, union
from recorder.config import BYBIT, DATA_DIR, FUTURES, GB, OKX, PAIRS_DEFAULT, PAIRS_FILE, PAIRS_MAX, ROOT, SPOT, STOP_FREE_GB, WARN_FREE_GB

STATE = DATA_DIR / "_state"
CRASH = STATE / "crash.txt"                 # traceback of the recorder
ERRORS = STATE / "gui_error.txt"            # tracebacks of this window
SETTINGS = STATE / "gui.json"
WANTED = STATE / "wanted.json"              # while it exists, the supervisor starts the recorder again
SILENT_S = 30                               # no news from the recorder for this long: say so
HUNG_S = 60                                 # the same while it is stopping: offer to terminate it
STOP_ANSWER_S = 30                          # it normally reacts to Stop within two seconds
COUNT_S = 60                                # how often the total recorded time is counted again

BG, PANEL, LINE, TEXT, SOFT = "#15181d", "#1d2128", "#2c323b", "#e9ebee", "#8f97a3"
LIVE, RED, AMBER = "#45c2a0", "#e36b6b", "#d9a441"
# Buttons: normal, under the mouse, pressed, border, caption
START = ("#27866d", "#2f997d", "#206f5a", "#27866d", "#ffffff")
STOP = ("#963a3a", "#ab4545", "#7f3030", "#963a3a", "#ffffff")
QUIET = (PANEL, "#272d36", "#181b21", LINE, "#c3c8d0")
CHOSEN, OTHER = (PANEL, PANEL, PANEL, LINE, TEXT), (BG, PANEL, BG, BG, SOFT)       # the language switch
WIDTH = 544

reported = set()                            # where the errors already shown happened


# ---------------------------------------------------------------------------------------------------- errors of the window
def saved_language() -> str:
    try:
        language = json.loads(SETTINGS.read_text(encoding="utf-8"))["language"]
        if language in LANGUAGES:
            return language
    except (OSError, ValueError, KeyError, TypeError):      # the first start, or the file is damaged
        pass
    return default_language()


def report_error(kind: type[BaseException], error: BaseException, trace) -> None:
    """Show an unexpected error and keep its traceback: under pythonw there is no console to print it to."""
    place = "".join(traceback.format_tb(trace))
    if place in reported:                   # refresh() would repeat it every second
        return
    reported.add(place)
    tr = Translator(saved_language())
    lines = [tr("window_error", error=f"{kind.__name__}: {error}")]
    if issubclass(kind, ImportError):
        lines.append(tr("window_error_import"))
    try:
        STATE.mkdir(parents=True, exist_ok=True)
        with open(ERRORS, "a", encoding="utf-8") as f:
            f.write(f"{datetime.now():%Y-%m-%d %H:%M:%S}\n{''.join(traceback.format_exception(kind, error, trace))}\n")
        lines.append(tr("window_error_file", path=ERRORS))
    except OSError:
        pass
    ctypes.windll.user32.MessageBoxW(None, "\n\n".join(lines), tr("app"), 0x10010)     # error icon, in the foreground


try:
    from PIL import Image, ImageDraw, ImageTk

    from recorder.codes import STATUS_FORMAT, ExitCode, State
except ImportError:                         # a library is missing or Python is too old
    report_error(*sys.exc_info())
    sys.exit(1)

ENDING = (State.STOPPING, State.STOPPED, State.DISK, State.ERROR)      # what a running recorder shows on its way out


# ---------------------------------------------------------------------------------------------------- state of the recorder
def locked(name: str) -> bool:
    """A process keeps the first byte of its lock file locked, so others cannot read it. Once the process is gone they can."""
    try:
        with open(STATE / name, "rb") as f:
            f.read(1)
        return False
    except FileNotFoundError:
        return False
    except PermissionError:
        return True


def recorder_running() -> bool:
    return locked("lock")


def parse_status(text: bytes) -> dict | None:
    """The contents of status.json; None if the file is damaged or another version of the recorder wrote it."""
    try:
        status = json.loads(text)
    except ValueError:
        return None
    return status if isinstance(status, dict) and status.get("format") == STATUS_FORMAT else None


def read_restart() -> dict | None:
    """What the supervisor says while the recorder is down and about to be started again."""
    try:
        return json.loads((STATE / "restart.json").read_bytes())
    except (OSError, ValueError):           # usually: the recorder is at work
        return None


def crash_time() -> float | None:
    try:
        return CRASH.stat().st_mtime
    except OSError:                         # usually: there was no crash
        return None


class Watcher(threading.Thread):
    """Reads the files of the recorder outside the window thread, so that a slow disk does not freeze the window."""

    def __init__(self, window: int):
        super().__init__(daemon=True)
        self.window = window
        self.running = False                # the recorder or its supervisor
        self.restart: dict | None = None    # the recorder has died, and the status is still the one it has left
        self.status: dict | None = None
        self.when: datetime | None = None   # when the status was written
        self.free: int | None = None
        self.crash: float | None = None     # when crash.txt was written
        self.changed = time.monotonic()     # when the status last changed
        self.pause = 1.0
        self.look()

    def look(self) -> None:
        supervised = locked("supervisor.lock")
        running = supervised or recorder_running()      # first of all: if the process is gone by now, the status on disk is final
        restart = read_restart() if supervised else None
        try:
            status = parse_status((STATE / "status.json").read_bytes())
            self.when = datetime.fromtimestamp((STATE / "status.json").stat().st_mtime)
            foreign = status is None
        except FileNotFoundError:
            status, foreign = None, False
        except OSError:                     # the file is just being replaced
            return
        if restart or (status or {}).get("seq") != (self.status or {}).get("seq"):
            self.changed = time.monotonic()
        self.free = shutil.disk_usage(ROOT).free
        self.crash = None if foreign else crash_time()      # the report next to a foreign status is not ours either
        self.status, self.running, self.restart = status, running, restart

    def silent(self) -> float:
        return time.monotonic() - self.changed

    def run(self) -> None:
        while True:
            time.sleep(self.pause)
            try:
                self.look()
            except OSError:
                pass
            # An empty message to the window: while another program captures it (screen recording), Tk timers sometimes sleep until
            # the next message, and the numbers in the window stand still
            ctypes.windll.user32.PostMessageW(ctypes.c_void_p(self.window), 0, 0, 0)


class Counter(threading.Thread):
    """Counts the total recorded time. The first look at a large data folder takes a while, so it has a thread of its own."""

    def __init__(self):
        super().__init__(daemon=True)
        self.covered: list[Interval] | None = None      # None: not counted yet

    def run(self) -> None:
        recording = Recording(DATA_DIR, CACHE)
        while True:
            self.covered = union(recording.scan() + earlier(HISTORY))
            time.sleep(COUNT_S)


# ---------------------------------------------------------------------------------------------------- appearance
def dark_title(window: tk.Misc) -> None:
    """A dark title bar; where Windows cannot do that, the usual one stays."""
    window.update_idletasks()
    frame = ctypes.c_void_p(int(window.wm_frame(), 16))
    r, g, b = (int(BG[i:i + 2], 16) for i in (1, 3, 5))
    for attribute, value in ((19, 1), (20, 1), (35, r | g << 8 | b << 16)):     # dark theme (old and new number), color
        try:
            ctypes.windll.dwmapi.DwmSetWindowAttribute(frame, attribute, ctypes.byref(ctypes.c_int(value)), 4)
        except (OSError, AttributeError):
            pass


def show(window: tk.Misc) -> None:
    """Show and paint at once. If another program reads the window at the moment it appears (a screenshot), Tk loses the background."""
    def paint():
        if window.winfo_exists():
            ctypes.windll.user32.RedrawWindow(ctypes.c_void_p(int(window.wm_frame(), 16)), None, None, 0x181)   # all of it, now
    window.deiconify()
    window.update()
    paint()
    window.after(60, paint)


class Button(tk.Label):
    """A button with smooth corners: normal, under the mouse, pressed, disabled, and outlined when selected with Tab."""

    def __init__(self, app: "App", parent: tk.Misc, w: int, h: int, text: str, command: Callable[[], None], colors: tuple = QUIET,
                 font: int = 13, bold: bool = False):
        super().__init__(parent, bg=BG, bd=0, padx=0, pady=0, compound="center", takefocus=1, font=app.font(font, bold))
        self.app, self.box, self.command = app, (w, h), command
        self.over = self.down = self.focused = False
        self.bind("<Enter>", lambda e: self.hover(True))
        self.bind("<Leave>", lambda e: self.hover(False))
        self.bind("<Button-1>", self.press)
        self.bind("<ButtonRelease-1>", self.release)
        self.bind("<FocusIn>", lambda e: self.outline(True))
        self.bind("<FocusOut>", lambda e: self.outline(False))
        self.bind("<space>", lambda e: self.invoke())
        self.bind("<Return>", lambda e: self.invoke())
        self.set(text, colors)

    def set(self, text: str, colors: tuple, enabled: bool = True) -> None:
        self.caption, self.colors, self.enabled = text, colors, enabled
        self.paint()

    def paint(self) -> None:
        normal, over, down, border, fg = self.colors
        fill = down if self.down else over if self.over else normal
        if not self.enabled:
            fill, border, fg = PANEL, LINE, SOFT
        self.app.put(self, text=self.caption, fg=fg, cursor="hand2" if self.enabled else "",
                     image=self.app.image(*self.box, fill, TEXT if self.focused and self.enabled else border))

    def hover(self, over: bool) -> None:
        self.over = over
        self.down = self.down and over
        self.paint()

    def outline(self, focused: bool) -> None:
        self.focused = focused
        self.paint()

    def press(self, event: tk.Event) -> None:
        self.down = True
        self.paint()

    def release(self, event: tk.Event) -> None:
        clicked = self.down and self.over
        self.down = False
        self.paint()
        if clicked:
            self.invoke()

    def invoke(self) -> None:
        if self.enabled:
            self.command()


class App:
    def __init__(self):
        self.root = root = tk.Tk()
        root.report_callback_exception = report_error
        root.withdraw()
        root.iconbitmap(default=str(ROOT / "icon.ico"))
        root.configure(bg=BG)
        root.resizable(False, False)
        root.protocol("WM_DELETE_WINDOW", self.on_close)
        self.tr = Translator(saved_language())
        self.watcher = Watcher(root.winfo_id())
        self.counter = Counter()
        self.count = tk.StringVar(value=str((self.watcher.status or {}).get("count", PAIRS_DEFAULT)))
        self.process: subprocess.Popen | None = None        # started by this window, until it reports in status.json
        self.launched = 0.0                 # when that was, Unix seconds
        self.previous: str | None = None    # run_id of the status that was on disk at that moment
        self.stop_since: float | None = None        # when Stop was pressed; None: it was not
        self.stop_sent: str | None = None   # which run the command has been passed to
        self.stop_error = ""                # why it could not be passed
        self.message: tuple[str, dict] | None = None        # what came of the last button; shown while nothing is recorded
        self.was_running = False
        self.quit_after = False
        self.dialog = self.timer_id = None
        self.dpi = self.window_dpi()
        self.build()
        self.refresh()
        dark_title(root)
        show(root)
        self.watcher.start()
        self.counter.start()
        root.bind("<Map>", lambda e: e.widget is root and self.refresh())

    # ---------------------------------------------------------------- drawing
    def window_dpi(self) -> int:
        return ctypes.windll.user32.GetDpiForWindow(ctypes.c_void_p(self.root.winfo_id())) or 96

    def px(self, n: float) -> int:
        return round(n * self.dpi / 96)

    def font(self, n: int, bold: bool = False) -> tuple[str, int]:
        return "Segoe UI Semibold" if bold else "Segoe UI", -self.px(n)

    def image(self, w: int, h: int, fill: str, border: str, radius: int = 6, behind: str = BG) -> "ImageTk.PhotoImage":
        """A rectangle with smooth corners; identical ones are drawn once."""
        key = (w, h, fill, border, radius, behind)
        if key not in self.images:
            w, h, s = self.px(w), self.px(h), 4
            im = Image.new("RGB", (w * s, h * s), behind)
            ImageDraw.Draw(im).rounded_rectangle((0, 0, w * s - 1, h * s - 1), self.px(radius) * s, fill, border, max(1, self.px(1)) * s)
            self.images[key] = ImageTk.PhotoImage(im.resize((w, h), Image.LANCZOS), master=self.root)
        return self.images[key]

    def put(self, widget: tk.Widget, **options) -> None:
        """Change only what differs from what the window already shows."""
        shown = self.shown.setdefault(widget, {})
        new = {k: v for k, v in options.items() if shown.get(k) != v}
        if new:
            widget.config(**new)
            shown.update(new)

    def label(self, parent: tk.Misc, font: int = 13, bold: bool = False, fg: str = TEXT, bg: str = BG, **options) -> tk.Label:
        return tk.Label(parent, bg=bg, fg=fg, font=self.font(font, bold), bd=0, padx=0, pady=0, **options)

    def build(self) -> None:
        px, tr = self.px, self.tr
        self.images, self.shown = {}, {}
        self.root.title(tr("app"))
        self.box = box = tk.Frame(self.root, bg=BG)
        box.pack(padx=px(24), pady=px(16))

        head = tk.Frame(box, bg=BG)
        head.pack(fill="x")
        self.label(head, 20, True, text=tr("app")).pack(side="left")
        self.switch = {}
        for language in reversed(LANGUAGES):
            self.switch[language] = Button(self, head, 32, 24, language.upper(), lambda language=language: self.set_language(language),
                                           CHOSEN if language == tr.language else OTHER, 12)
            self.switch[language].pack(side="right")
        self.timer = self.label(head, 20, True, anchor="e")     # labels take all the room they have: long texts leave no traces
        self.timer.pack(side="left", fill="x", expand=True, padx=(0, px(12)))
        line = tk.Frame(box, bg=BG)
        line.pack(fill="x", pady=(px(8), 0))
        self.dot = tk.Label(line, bg=BG, bd=0)
        self.dot.pack(side="left", padx=(0, px(8)))
        self.total = self.label(line, 12, fg=SOFT)
        self.total.pack(side="right")
        self.title = self.label(line, 15, True, anchor="w")
        self.title.pack(side="left", fill="x", expand=True)
        hint = tk.Frame(box, bg=BG)
        hint.pack(fill="x", pady=(px(4), px(8)))
        hint.rowconfigure(0, minsize=px(40))
        hint.columnconfigure(0, weight=1)
        self.hint = self.label(hint, fg=SOFT, justify="left", anchor="nw", wraplength=px(WIDTH))
        self.hint.grid(sticky="nsew")
        self.crash_row = tk.Frame(hint, bg=BG)
        self.label(self.crash_row, text=tr("crash_file", path=CRASH.relative_to(ROOT))).pack(side="left")
        Button(self, self.crash_row, 104, 32, tr("open"), lambda: os.startfile(CRASH)).pack(side="right")

        self.button = Button(self, box, WIDTH, 64, tr("start"), self.on_button, START, 20, True)
        self.button.pack()

        grid = tk.Frame(box, bg=BG)
        grid.pack(pady=px(16))
        self.tiles = {}
        for i, key in enumerate(("pairs", "rate", "liq", "oi", "today", "free")):
            tile = tk.Label(grid, bg=BG, bd=0, image=self.image(176, 96, PANEL, LINE))
            tile.grid(row=i // 3, column=i % 3, padx=(px(8) if i % 3 else 0, 0), pady=(px(8) if i > 2 else 0, 0))
            value = self.label(tile, 24, True, bg=PANEL, anchor="w")
            value.place(x=px(16), y=px(10), width=px(152))
            self.label(tile, 13, bg=PANEL, text=tr(f"tile_{key}")).place(x=px(16), y=px(45))
            note = self.label(tile, 12, fg=SOFT, bg=PANEL, anchor="w")
            note.place(x=px(16), y=px(65), width=px(152))
            self.tiles[key] = value, note

        strip = tk.Label(box, bg=BG, bd=0, image=self.image(WIDTH, 56, PANEL, LINE))
        strip.pack(pady=(0, px(16)))
        self.sources = {}                           # where the data comes from: a dot, the name, a short figure
        for x, key in ((14, FUTURES), (152, SPOT), (278, BYBIT), (408, OKX)):
            dot = tk.Label(strip, bg=PANEL, bd=0)
            dot.place(x=px(x), y=px(14))
            self.label(strip, 12, bg=PANEL, text=tr(key)).place(x=px(x + 14), y=px(9))
            note = self.label(strip, 12, fg=SOFT, bg=PANEL, anchor="w")
            note.place(x=px(x + 14), y=px(29), width=px(114))
            self.sources[key] = dot, note

        self.warning = self.label(box, fg=AMBER, justify="left", anchor="w", wraplength=px(WIDTH))
        self.tools = row = tk.Frame(box, bg=BG)
        row.pack(fill="x")
        self.count_label = self.label(row, fg=SOFT, anchor="w")
        Button(self, row, 136, 32, tr("open_data"), self.open_data).pack(side="right")
        Button(self, row, 104, 32, tr("open_pairs"), self.open_pairs).pack(side="right", padx=px(8))
        Button(self, row, 32, 32, "+", lambda: self.step(1), font=15).pack(side="right")
        cell = tk.Label(row, bg=BG, bd=0, image=self.image(48, 32, PANEL, LINE))
        cell.pack(side="right", padx=px(4))
        entry = tk.Entry(cell, textvariable=self.count, justify="center", font=self.font(13, True), bg=PANEL, fg=TEXT, bd=0,
                         insertbackground=TEXT, selectbackground=START[0], selectforeground=TEXT, highlightthickness=0)
        entry.place(x=px(4), y=px(5), width=px(40), height=px(22))
        entry.bind("<FocusIn>", lambda e: self.put(cell, image=self.image(48, 32, PANEL, TEXT)))
        entry.bind("<FocusOut>", lambda e: self.put(cell, image=self.image(48, 32, PANEL, LINE)))
        Button(self, row, 32, 32, "−", lambda: self.step(-1), font=15).pack(side="right")
        self.count_label.pack(side="left", fill="x", expand=True)
        row = tk.Frame(box, bg=BG)
        row.pack(fill="x", pady=(px(12), 0))
        self.resume = Button(self, row, 20, 20, "", self.toggle_resume, font=12)
        self.resume.pack(side="left", padx=(0, px(8)))
        caption = self.label(row, fg=SOFT, text=tr("resume"), cursor="hand2")
        caption.pack(side="left")
        caption.bind("<Button-1>", lambda e: self.resume.invoke())

        tk.Frame(box, bg=LINE, height=max(1, px(1))).pack(fill="x", pady=(px(16), px(8)))
        foot = tk.Frame(box, bg=BG)
        foot.pack(fill="x")
        self.clock = self.label(foot, 12, fg=SOFT, anchor="w")
        self.clock.pack(side="left", fill="x", expand=True)
        self.breaks = self.label(foot, 12, fg=SOFT)
        self.breaks.pack(side="right")
        self.last = self.label(box, 12, fg=SOFT, justify="left", anchor="w", wraplength=px(WIDTH))
        self.last.pack(fill="x", pady=(px(4), 0))

    def rebuild(self) -> None:
        self.box.destroy()
        self.build()

    def set_language(self, language: str) -> None:
        if language == self.tr.language:
            return
        self.tr = Translator(language)
        try:
            STATE.mkdir(parents=True, exist_ok=True)
            SETTINGS.write_text(json.dumps({"language": language}), encoding="utf-8")
        except OSError:                             # the next start will not remember the choice, nothing more
            pass
        by_keyboard = self.root.focus_get() in self.switch.values()
        self.rebuild()
        if by_keyboard:
            self.switch[language].focus_set()
        self.refresh()

    # ---------------------------------------------------------------- state
    def current(self) -> dict | None:
        """The status, unless it is still the one of the previous run and the recorder started here has yet to replace it."""
        st = self.watcher.status
        return None if self.process and st and st["run_id"] == self.previous else st

    def crashed(self) -> bool:
        """Whether crash.txt belongs to the latest launch: a recorder that could not even start leaves an older one as it was."""
        w = self.watcher
        gone = not w.running or w.restart
        return bool(gone and w.crash is not None and w.crash > max(self.launched, (w.status or {}).get("started", 0)))

    def view(self) -> tuple[str, str, str, str]:
        """-> (kind, title, color, hint). The kind says what the big button does: on - Stop, off - Start, hung - terminate the
        recorder, wait - nothing for now."""
        w = self.watcher
        if w.running and not self.was_running:      # whatever the last button led to, it is over
            self.message = None
        self.was_running = w.running
        if self.process:
            code = self.process.poll()
            if w.running and (self.current() or code == ExitCode.ALREADY_RUNNING):
                self.process = None                 # the status is enough from here on
            elif not w.running and code is not None:
                self.start_ended(code)
        return self.view_running(self.current()) if w.running or self.process else self.view_stopped()

    def start_ended(self, code: int) -> None:
        """The process started here is gone before the window has seen it at work."""
        own, self.process = self.current(), None
        if not code or own:                         # a status of its own says more than the exit code
            return
        crash = crash_time()
        if code == ExitCode.ALREADY_RUNNING:
            self.message = "start_busy", {}
        elif crash and crash > self.launched:
            self.message = "start_crashed", {"path": CRASH.relative_to(ROOT)}
        else:
            self.message = "start_failed", {"folder": Path(sys.executable).parent, "code": code}

    def view_running(self, st: dict | None) -> tuple[str, str, str, str]:
        w, tr = self.watcher, self.tr
        state = st["state"] if st else None
        if self.stop_since is not None or state in ENDING and not w.restart:
            return self.view_stopping(state)
        if w.restart:
            return "on", tr("restarting"), AMBER, tr("restarting_hint", code=w.restart["exit_code"], attempt=w.restart["attempt"],
                                                     seconds=max(1, round(w.restart["next_ms"] / 1000 - time.time())))
        if w.silent() > SILENT_S:
            return "on", tr("silent"), RED, tr("silent_hint", seconds=int(w.silent()))
        if not st:
            return "wait", tr("starting"), TEXT, ""
        if st["offline_s"]:
            hint = tr("offline_hint", seconds=st["offline_s"])
            if state == State.STARTING and st["error"]:         # later the error is at the bottom of the window
                hint += " " + tr("offline_why", trouble=tr.message(st["error"]))
            return "on", tr("offline"), AMBER, hint
        if state == State.STARTING:
            return "on", tr("connecting"), TEXT, tr.sentence(tr.trouble(st["error"]) if st["error"] else tr("connecting_hint"))
        missing = st["pairs_alive"] - st["pairs_live"]
        if st["disk_bad"]:
            return "on", tr("not_saved"), RED, tr("not_saved_hint")
        if missing:
            return "on", tr("some_pairs"), AMBER, tr("some_pairs_hint", missing=missing, total=st["pairs_alive"])
        if st["problems"]:
            problems = tr.sentence("; ".join(map(tr.message, st["problems"])))
            return "on", tr("with_problem"), AMBER, f"{tr('with_problem_hint')} {problems}"
        hint = ("first_books_hint" if st["pairs_first"] else "books_again_hint" if st["pairs_synced"] < st["pairs_alive"] else
                "recording_hint")
        return "on", tr("recording"), LIVE, tr(hint)

    def view_stopping(self, state: str | None) -> tuple[str, str, str, str]:
        w, tr = self.watcher, self.tr
        waited = 0.0
        if self.stop_since is not None:
            self.send_stop()
            waited = time.monotonic() - self.stop_since
        if w.silent() > HUNG_S:
            return "hung", tr("silent"), RED, tr("hung_hint", seconds=w.silent())
        if waited > STOP_ANSWER_S and state not in ENDING:
            return "hung", tr("not_stopping"), RED, (tr("stop_refused_hint", error=self.stop_error) if self.stop_error else
                                                     tr("stop_ignored_hint", seconds=waited))
        hint = (tr("stop_failed_hint", error=self.stop_error) if self.stop_error else tr("stopping_hint") if state else
                tr("stop_queued_hint"))
        return "wait", tr("stopping"), TEXT, hint

    def view_stopped(self) -> tuple[str, str, str, str]:
        w, tr = self.watcher, self.tr
        self.stop_since = self.stop_sent = None
        self.stop_error = ""
        if self.message:
            key, params = self.message
            return "off", tr("stopped"), SOFT if key == "killed" else RED, tr(key, **params)
        st = w.status
        state = st["state"] if st else None
        if not st and self.crashed():               # it did not live long enough to write a status
            return "off", tr("stopped"), RED, tr("start_crashed", path=CRASH.relative_to(ROOT))
        if state in (State.STARTING, State.RECORDING, State.STOPPING):
            return "off", tr("interrupted"), RED, tr("interrupted_hint", when=w.when)
        if state == State.DISK:
            return "off", tr("stopped_disk"), RED, tr.sentence(tr.message(st["reason"]))
        if state == State.ERROR:
            return "off", tr("stopped_error"), RED, f"{tr.sentence(tr.message(st['reason']))} {tr('stopped_error_hint')}"
        return "off", tr("stopped"), SOFT, tr("stopped_hint")

    def schedule(self, ms: int) -> None:
        if self.timer_id:
            self.root.after_cancel(self.timer_id)
        self.timer_id = self.root.after(ms, self.refresh)

    def refresh(self) -> None:
        self.schedule(1000)                         # first of all, so that an error below does not stop the updates
        kind, title, color, hint = self.view()
        busy = kind == "wait" or self.process
        self.watcher.pause = 0.3 if busy else 1.0
        if busy:
            self.schedule(300)
        if self.quit_after and kind == "off":
            self.root.destroy()
            return
        self.kind = kind
        if self.root.state() == "iconic":           # minimized: nothing to draw
            self.watcher.pause = 0.3 if busy else 3.0
            return
        if self.window_dpi() != self.dpi:           # the window was dragged to a screen with a different scale
            self.dpi = self.window_dpi()
            self.rebuild()
        self.put(self.title, text=title, fg=color)
        self.put(self.dot, image=self.image(10, 10, color, color, 5))
        self.put(self.hint, text=hint)
        if self.crashed():
            self.crash_row.grid(row=1, sticky="ew")
        else:
            self.crash_row.grid_remove()
        text, colors = {"on": (self.tr("stop"), STOP), "off": (self.tr("start"), START), "wait": (title, QUIET),
                        "hung": (self.tr("force_stop"), STOP)}[kind]
        self.button.set(text, colors, kind != "wait")
        self.resume.set("✓" if autostart.enabled() else "", QUIET)
        self.show_values()

    def show_values(self) -> None:
        w, tr, st = self.watcher, self.tr, self.watcher.status or {}
        live = w.running and not w.restart and st.get("state") in (State.RECORDING, State.STOPPING) and self.current() is not None
        same_day = w.running or st.get("day") == time.strftime("%Y-%m-%d", time.gmtime())
        v = dict.fromkeys(self.tiles, ("—", ""))
        clock, breaks, last = tr("data_path", path=DATA_DIR), "", ""
        warnings, low = [], w.free is not None and w.free < WARN_FREE_GB * GB
        if st:
            v["today"] = tr("size", bytes=st["bytes_today"] if same_day else 0), tr("today_note", bytes=st["bytes_total"])
            v["liq"] = (tr("number", n=st["liquidations_today"] if same_day else 0),        # Bybit and OKX have cells of their own below
                        tr("liq_note", n=st["liquidations"][FUTURES]) if same_day else "")
            if not w.running:
                last = tr("last_run", when=w.when, seconds=st["elapsed_s"])
        if w.free is not None:
            v["free"] = tr("size", bytes=w.free), tr("free_stop", limit=STOP_FREE_GB)
        if live:
            total, alive, synced = st["pairs_total"], st["pairs_alive"], st["pairs_synced"]
            books = (tr("books_some", n=synced) if synced < alive else tr("delisted", n=total - alive) if alive < total else
                     tr("books_all"))
            v["pairs"] = f"{st['pairs_live']} / {total}", books
            v["rate"] = tr("number", n=st["updates_s"]), tr("rate_note")
            v["oi"] = tr("number", n=st["oi_samples"]), tr("oi_note")
            if st["elapsed_s"] > 180 and st["bytes_run"] and not low:
                days = int((w.free - STOP_FREE_GB * GB) / (st["bytes_run"] / st["elapsed_s"] * 86400))
                v["free"] = v["free"][0], tr("free_days", days=days)
            d = st["pc_diff_ms"] / 1000
            clock = (tr("clock_unknown") if not st["clock_known"] else tr("clock_exact") if abs(d) < 0.1 else
                     tr("clock_fast" if d > 0 else "clock_slow", seconds=abs(d)))
            breaks = tr("breaks", reconnects=st["reconnects"], gaps=st["gaps"])
            if st["error"]:
                last = tr("last_trouble", when=datetime.fromtimestamp(st["error_ms"] / 1000), trouble=tr.trouble(st["error"]))
            elif not (st["reconnects"] or st["gaps"] or st["problems"] or st["offline_s"] or st["disk_bad"] or st["pairs_live"] < alive or
                      w.silent() > SILENT_S or any(x["ok"] is False for x in st["sources"])):
                last = tr("no_troubles")            # only if nothing else in the window says otherwise
            if st["notes"]:
                warnings.append(tr("notes", notes="; ".join(map(tr.message, st["notes"]))))
        if low and w.free > STOP_FREE_GB * GB:
            warnings.append(tr("low_space", limit=STOP_FREE_GB))
        for key, (value, note) in v.items():
            self.put(self.tiles[key][0], text=value, fg=SOFT if value == "—" else AMBER if key == "free" and low else TEXT)
            self.put(self.tiles[key][1], text=note)
        states = {x["id"]: x for x in st["sources"]} if live else {}
        for key, (dot, note) in self.sources.items():
            x = states.get(key)
            color = {True: LIVE, False: AMBER, None: SOFT}[x["ok"] if x else None]
            self.put(dot, image=self.image(8, 8, color, color, 4, PANEL))
            self.put(note, text=tr.message(x) if x else "—")
        self.put(self.timer, text=tr("timer", seconds=st["elapsed_s"] + min(w.silent(), SILENT_S)) if live else "")
        self.put(self.total, text=self.total_text(st["seq"] if live and st["pairs_live"] else None))
        self.put(self.clock, text=clock)
        self.put(self.breaks, text=breaks)
        self.put(self.last, text=last)
        self.put(self.count_label, text=tr("count_next" if live and self.count.get() != str(st["count"]) else "count"))
        self.put(self.warning, text="\n".join(warnings))
        if warnings and not self.warning.winfo_manager():
            self.warning.pack(fill="x", pady=(0, self.px(16)), before=self.tools)
        elif not warnings and self.warning.winfo_manager():
            self.warning.pack_forget()

    def total_text(self, now: int | None) -> str:
        """now: the clock of the recorder while data is coming in."""
        covered, tr = self.counter.covered, self.tr
        if covered is None:
            return tr("total_counting")
        if now:                                     # the current minute is not on disk yet
            covered = union([*covered, minute_at(now)])
        n = minutes(covered)
        return tr("total_days" if n >= 1440 else "total", hours=n // 60, days=n / 1440)

    # ---------------------------------------------------------------- actions
    def on_button(self) -> None:
        {"on": self.stop, "off": self.start, "hung": self.ask_kill}[self.kind]()
        self.refresh()

    def step(self, d: int) -> None:
        n = self.count.get().strip()
        self.count.set(str(min(PAIRS_MAX, max(1, (int(n) if n.isdecimal() else PAIRS_DEFAULT) + d))))
        self.refresh()

    def start(self) -> None:
        self.message = None
        n = self.count.get().strip()
        if not n.isdecimal() or not 1 <= int(n) <= PAIRS_MAX:
            self.message = "bad_count", {"limit": PAIRS_MAX}
            return
        self.previous = (self.watcher.status or {}).get("run_id")
        self.launched = time.time()
        self.watcher.changed = time.monotonic()     # its silence counts from now
        self.process = subprocess.Popen([str(Path(sys.executable).with_name("pythonw.exe")), "-m", "recorder", "--supervise", n],
                                        cwd=ROOT, creationflags=subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP)

    def stop(self) -> None:
        self.stop_since = time.monotonic()

    def send_stop(self) -> None:
        """Pass the Stop command on. Repeated with every refresh until it works out: a recorder that is only starting has no run_id
        to address it by yet, and the disk may refuse the file."""
        st = self.current()
        try:
            if st and self.stop_sent != st["run_id"]:
                (STATE / "stop").write_text(st["run_id"], encoding="utf-8")
                self.stop_sent = st["run_id"]
            self.stop_error = ""
        except OSError as e:
            self.stop_error = e.strerror or str(e)
        with suppress(OSError):                     # busy: the next refresh tries again, and the stop file tells the supervisor the same
            WANTED.unlink(missing_ok=True)

    def ask_kill(self) -> None:
        tr = self.tr
        self.ask(tr("kill_title"), tr("kill_text"), ((tr("kill_yes"), self.kill, STOP), (tr("kill_wait"), None, QUIET)))

    def kill(self) -> None:
        """Windows gives the id of a finished process to other programs, so its creation time and command line are checked as well."""
        import psutil  # needed only here
        if self.kind != "hung":             # it came back to life while the question was being read
            return
        st = self.current()
        if self.stop_since is None:         # it was stopping by itself: it must not be started again either
            self.stop()
        self.send_stop()
        try:
            if st:
                p = psutil.Process(st["pid"])
                if p.create_time() == st["started"] and {"-m", "recorder"} <= set(p.cmdline()) and recorder_running():
                    p.kill()                # compares the creation time once more by itself
                    self.message = "killed", {}
                    return
            elif self.process:              # started here and has not reported yet: there is no doubt which processes these are
                supervisor = psutil.Process(self.process.pid)
                for p in [supervisor, *supervisor.children(recursive=True)]:
                    with suppress(psutil.NoSuchProcess):
                        p.kill()
                self.process, self.message = None, ("killed", {})
                return
        except psutil.Error:
            pass
        tr = self.tr
        self.ask(tr("kill_failed_title"), tr("kill_failed_text"), ((tr("ok"), None, QUIET),))

    def toggle_resume(self) -> None:
        on = not autostart.enabled()
        if on and not (locked("supervisor.lock") or recorder_running()):
            WANTED.unlink(missing_ok=True)      # of a recording cut off long ago: the box is about the next ones
        autostart.enable(on)
        self.refresh()

    def open_data(self) -> None:
        DATA_DIR.mkdir(exist_ok=True)
        os.startfile(DATA_DIR)

    def open_pairs(self) -> None:
        if PAIRS_FILE.exists():
            os.startfile(PAIRS_FILE)
        else:
            tr = self.tr
            self.ask(tr("no_pairs_title"), tr("no_pairs_text"), ((tr("ok"), None, QUIET),))

    def on_close(self) -> None:
        if not self.watcher.running and not self.process:
            self.root.destroy()
            return

        def stop_and_quit():
            self.quit_after = True
            self.stop()
            self.refresh()
        tr = self.tr
        self.ask(tr("close_title"), tr("close_text"), ((tr("close_keep"), self.root.destroy, START),
                                                       (tr("close_stop"), stop_and_quit, STOP), (tr("cancel"), None, QUIET)))

    def ask(self, title: str, text: str, choices: tuple) -> None:
        """A question on top of the window; choices are (caption, action or None, colors)."""
        if self.dialog and self.dialog.winfo_exists():
            return
        px = self.px
        self.dialog = top = tk.Toplevel(self.root, bg=BG)
        top.withdraw()
        top.title(self.tr("app"))
        top.resizable(False, False)
        top.transient(self.root)
        box = tk.Frame(top, bg=BG)
        box.pack(padx=px(24), pady=px(24))
        self.label(box, 16, True, text=title).pack(anchor="w")
        self.label(box, fg=SOFT, justify="left", wraplength=px(320), text=text).pack(anchor="w", pady=(px(8), px(16)))

        def choose(action):
            top.destroy()
            if action:
                action()
        buttons = [Button(self, box, 320, 40, caption, lambda action=action: choose(action), colors, 14)
                   for caption, action, colors in choices]
        for button in buttons:
            button.pack(pady=(0, 0 if button is buttons[-1] else px(8)))
        top.bind("<Escape>", lambda e: top.destroy())
        dark_title(top)
        x = self.root.winfo_rootx() + (self.root.winfo_width() - top.winfo_reqwidth()) // 2
        top.geometry(f"+{x}+{self.root.winfo_rooty() + px(96)}")
        show(top)
        top.grab_set()
        top.focus_set()


def main() -> None:
    threading.excepthook = lambda args: report_error(args.exc_type, args.exc_value, args.exc_traceback)
    try:                                        # sharp letters at any scale, on a second screen too
        ctypes.windll.user32.SetProcessDpiAwarenessContext(ctypes.c_void_p(-4))
    except AttributeError:
        ctypes.windll.shcore.SetProcessDpiAwareness(1)
    ctypes.windll.shell32.SetCurrentProcessExplicitAppUserModelID("BinanceRecorder")
    App().root.mainloop()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        report_error(*sys.exc_info())
        sys.exit(1)

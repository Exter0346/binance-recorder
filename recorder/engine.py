"""The recorder as a whole: buffers between the network and the disk, the exchange clock, the status file and an orderly stop."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import shutil
import time
import traceback
from collections import Counter, deque
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

import psutil

from .codes import STATUS_FORMAT, Action, SourceCode, State, StopReason, Trouble
from .config import (
    BACKLOG_MAX,
    EVENTS_MAX,
    FLUSH_S,
    FUTURES,
    GB,
    LIQ_BACKLOG_MAX,
    OFFLINE_S,
    SAVE_MAX_S,
    STOP_FREE_GB,
    WARN_FREE_GB,
)
from .net import Clock, explain
from .sources.base import Source
from .sources.binance_futures import Futures
from .sources.binance_spot import Spot
from .sources.books import Books
from .sources.bybit import Bybit
from .sources.okx import Okx
from .tables import LIQ_COLUMNS, SCHEMAS, source_of
from .writer import LiqRow, Writer

log = logging.getLogger(__name__)

EXTRAS = (Spot, Bybit, Okx)
# Events worth a line on the console; all of them go to data/events anyway
LOG_LEVELS = {**dict.fromkeys(("START", "STOP", "SPOT_PAIRS", "CONN_CONNECTED", "CONN_ROTATED"), logging.INFO),
              **dict.fromkeys(("CONN_FAIL", "CONN_DISCONNECTED", "CONN_ROTATE_FAIL", "CONN_CLOCK_SYNC_FAIL", "GAP", "STALL", "LAG",
                               "REST_LIMIT", "SNAP_FAIL", "OI_FAIL", "REF_FAIL", "LIQ_BUSY", "DISK_LOW", "RESTART"), logging.WARNING),
              **dict.fromkeys(("ERROR", "WRITE_ERROR", "DROPPED"), logging.ERROR)}


class Recorder:
    """Owns the sources, the writer thread and the status file. Create it inside a running event loop."""

    def __init__(self, count: int, data: Path):
        self.count, self.data = count, data
        self.state_dir = data / "_state"
        self.loop = asyncio.get_running_loop()
        self.clock = Clock()
        self.run_id = f"{os.getpid()}-{time.perf_counter_ns()}"
        self.state = State.STARTING
        self.reason: dict | None = None             # why it stopped: a StopReason and its parameters
        self.stop_detail = ""                       # the same in words, for the journal
        self.final_state = State.STOPPED
        self.stopping, self.ready = asyncio.Event(), asyncio.Event()    # asked to stop; the main source is recording
        self.notes: list[dict] = []
        self.error: tuple[dict, int] | None = None  # the latest trouble and when it happened, ms
        self.t0 = self.now()
        self.started = psutil.Process().create_time()   # by it the window recognises exactly this process

        self.buf = {k: [] for k in SCHEMAS}
        self.liq_buf: list[LiqRow] = []
        self.liq_wait = Counter()                   # source -> liquidation rows with the writer thread
        self.backlog = Counter()                    # source -> book events with the writer thread
        self.said, self.said_hour = Counter(), None         # (source, kind of event) -> how many this hour
        self.came, self.marks, self.ticks = Counter(), {}, 0    # kind -> rows received; kind -> (files, rows, ticks): see unsaved()
        self.saving, self.saved_at = 0, 0.0         # batches the writer thread is working on; when it last finished one
        self.minute, self.flushed = self.clock.ms() // 60000, self.t0   # the current minute; when rows were last handed over
        self.seg_us = self.clock.ns() // 1000       # when the current minute file began
        self.rates = deque(maxlen=6)
        self.day = ""
        self.free: int | None = None
        self.status_failed: set[str] = set()        # sources (or "status") whose status could not be computed

        self.pool = ThreadPoolExecutor(1)           # writing to disk
        self.status_pool = ThreadPoolExecutor(1)    # status and the stop command: wait neither for the network nor for the data
        self.main = Futures(self)
        self.sources: dict[str, Source] = {s.key: s for s in (self.main, *(cls(self) for cls in EXTRAS))}
        self.writer = Writer(data, self.from_writer, self.broken_from_writer)

    def now(self) -> float:
        return self.loop.time()

    # ---------------------------------------------------------------- events and troubles
    def event(self, kind: str, detail: str = "", sym: str | None = None, prev_u: int | None = None, pu: int | None = None,
              u: int | None = None, src: str = FUTURES) -> None:
        """A line in the journal, data/events. The kinds are described in FORMAT.md."""
        if src != FUTURES or kind == "MESSAGE_ERROR":       # a flood of identical events must not fill memory and disk
            self.said[src, kind] += 1
            if self.said[src, kind] > EVENTS_MAX:
                return
        self.buf["events"].append((self.clock.ms(), src, sym, kind, detail, prev_u, pu, u))
        log.log(LOG_LEVELS.get(kind, logging.DEBUG), "%s %s%s: %s", src, kind, f" {sym}" if sym else "", detail)

    def suppressed(self) -> None:
        """Once an hour and at the stop: how many events above EVENTS_MAX were not written."""
        said, self.said = self.said, Counter()
        for (src, kind), n in said.items():
            if n > EVENTS_MAX:
                detail = f"{kind}: the first {EVENTS_MAX} of this hour are recorded, {n - EVENTS_MAX} more are not"
                self.buf["events"].append((self.clock.ms(), src, None, "SUPPRESSED", detail, None, None, None))

    def trouble(self, code: Trouble, action: Action | None = None, **params) -> None:
        self.error = dict(code=code, action=action, **params), self.clock.ms()

    def from_writer(self, kind: str, detail: str, sym: str | None = None, src: str = FUTURES) -> None:
        self.loop.call_soon_threadsafe(self.event, kind, detail, sym, None, None, None, src)
        trouble = {"WRITE_ERROR": (Trouble.DISK_WRITE_FAILED, Action.RETRYING), "DROPPED": (Trouble.DATA_LOST,),
                   "LIQ_BUSY": (Trouble.LIQ_FILE_BUSY, Action.WRITING_LATER)}.get(kind)
        if trouble and src == FUTURES:
            self.loop.call_soon_threadsafe(self.trouble, *trouble)

    def broken_from_writer(self, src: str, sym: str, reason: str) -> None:
        def do():
            source = self.sources[src]
            p = source.pairs[sym]
            source.broken(p, reason)
            p.retry_at = self.now() + 60
        self.loop.call_soon_threadsafe(do)

    # ---------------------------------------------------------------- status
    def status_error(self, key: str) -> None:
        """Status could not be computed. It is retried every second, so only the first failure in a row is journaled."""
        if key not in self.status_failed:
            self.status_failed.add(key)
            self.event("ERROR", traceback.format_exc()[-2000:], src=key if key in self.sources else FUTURES)

    def source_state(self, source: Source, now: float) -> dict:
        try:
            st = source.state(now)
            if source is not self.main and (source.key in self.writer.failed or source.key in self.writer.liq_waiting or
                                            self.unsaved(source.key)):
                st = dict(id=source.key, ok=False, code=SourceCode.NOT_SAVED)
            self.status_failed.discard(source.key)
            return st
        except Exception:                           # failing to show one source must not stop the recording of the others
            self.status_error(source.key)
            return dict(id=source.key, ok=False, code=SourceCode.STATUS_FAILED)

    def status(self) -> dict:
        """The contents of status.json: docs/STATUS.md."""
        now, main = self.now(), self.main
        ms = self.clock.ms()
        day = self.day = f"{datetime.fromtimestamp(ms / 1000, UTC):%Y-%m-%d}"
        alive, live, silent = main.live(now)
        self.rates.append((now, main.updates))
        rate = (main.updates - self.rates[0][1]) / max(now - self.rates[0][0], 1)
        liq = {src: self.writer.liq_day.get((src, day), 0) for src in LIQ_COLUMNS}
        error, error_ms = self.error or (None, None)
        return dict(format=STATUS_FORMAT, run_id=self.run_id, pid=os.getpid(), count=self.count, state=self.state, reason=self.reason,
                    notes=self.notes, seq=ms, elapsed_s=int(now - self.t0),
                    pairs_total=len(main.pairs), pairs_alive=len(alive), pairs_live=len(live),
                    pairs_synced=sum(p.synced for p in alive), pairs_first=sum(p.next_snap is None for p in alive),
                    offline_s=max(1, int(silent)) if silent > OFFLINE_S or alive and not live else 0,
                    disk_bad=self.disk_bad(now), problems=main.problems(now, alive), started=self.started,
                    updates_s=round(rate), liquidations_today=sum(liq.values()), liquidations=liq, oi_samples=main.oi_count, day=day,
                    sources=[self.source_state(s, now) for s in self.sources.values()],
                    bytes_today=self.writer.day_bytes[day], bytes_total=self.writer.total, bytes_run=self.writer.written,
                    free_bytes=self.free, low_space=self.free is not None and self.free < WARN_FREE_GB * GB,
                    reconnects=main.reconnects, gaps=main.gaps, snapshots=main.snaps, clock_known=self.clock.rtt is not None,
                    pc_diff_ms=round(self.clock.pc_diff_now()), error=error, error_ms=error_ms)

    def status_text(self) -> str | None:
        """status() as JSON. None if that failed: whatever happens here must not get in the way of saving data."""
        try:
            text = json.dumps(self.status())
            self.status_failed.discard("status")
            return text
        except Exception:
            self.status_error("status")
            return None

    def disk_bad(self, now: float) -> bool:
        return FUTURES in self.writer.failed or self.saving > 0 and now - self.saved_at > 30 or self.unsaved(FUTURES)

    def unsaved(self, src: str) -> bool:
        """A safety net for any cause: rows of the source keep coming, but no file with them has appeared for SAVE_MAX_S. Time is
        counted in seconds of tick_loop at work, so that sleep of the PC does not count."""
        bad = False
        for kind in [k for k in SCHEMAS if source_of(k) == src] + [f"{src}/liquidations"]:
            files, rows = self.writer.files[kind], self.came[kind] + len(self.buf.get(kind, ()))
            was_files, was_rows, at = self.marks.get(kind, (None, 0, 0))
            if files != was_files or rows == was_rows:
                self.marks[kind] = files, rows, self.ticks
            elif self.ticks - at > SAVE_MAX_S:
                bad = True
        return bad

    def write_status(self, text: str | None) -> tuple[bool, int | None]:
        """In a thread of its own. -> (are we asked to stop, free bytes or None if unknown). Does not raise."""
        tmp = self.state_dir / "status.tmp"
        try:
            if text is not None:
                tmp.write_text(text, encoding="utf-8")
                os.replace(tmp, self.state_dir / "status.json")
        except OSError:                             # the window is just reading the file: it will be updated in a second
            pass
        try:
            stop = (self.state_dir / "stop").read_text() == self.run_id
        except (OSError, ValueError):
            stop = False
        try:
            free = shutil.disk_usage(self.data).free
        except OSError:
            free = None
        return stop, free

    async def tick_loop(self) -> None:
        """Once a second: liquidations to disk, tables, status, free space, the stop command."""
        writing = None
        while True:
            await asyncio.sleep(1)
            self.ticks += 1
            if self.liq_buf or self.writer.liq:
                self.flush_liq()
            minute = self.clock.ms() // 60000
            if minute // 60 != self.said_hour:
                self.said_hour = minute // 60
                self.suppressed()
            if minute != self.minute or self.now() - self.flushed >= FLUSH_S:
                self.flush(minute != self.minute)
                self.minute, self.flushed = minute, self.now()
            if writing is None:                     # do not wait: a hanging disk must not stop everything else
                writing = self.status_pool.submit(self.write_status, self.status_text())
            if not writing.done():
                continue
            (stop, self.free), writing = writing.result(), None
            if stop:
                self.finish(StopReason.STOP_REQUESTED, "stop requested")
            elif self.free is not None and self.free < STOP_FREE_GB * GB:
                free_gb = round(self.free / GB, 1)
                self.event("DISK_LOW", f"{free_gb:.1f} GB free")
                self.finish(StopReason.DISK_LOW, f"less than {STOP_FREE_GB} GB of disk space left", State.DISK,
                            free_gb=free_gb, limit_gb=STOP_FREE_GB)

    def finish(self, code: StopReason, detail: str, state: State = State.STOPPED, **params) -> None:
        """Ask the recorder to stop; run() then saves everything and returns."""
        if not self.stopping.is_set():
            self.reason, self.stop_detail, self.final_state = dict(code=code, **params), detail, state
            self.stopping.set()

    # ---------------------------------------------------------------- handing data over to the writer thread
    def guard_thread(self, fn: Callable, *args, src: str = FUTURES) -> bool:
        try:
            fn(*args)
            return True
        except Exception as e:
            self.from_writer("WRITE_ERROR", f"{e!r}: {traceback.format_exc()[-1500:]}", None, src)
            return False

    def flush_liq(self, final: bool = False) -> None:
        rows, self.liq_buf = self.liq_buf, []
        new = Counter(src for src, *_ in rows)
        self.came.update({f"{src}/liquidations": n for src, n in new.items()})
        for src, n in list(new.items()):
            if src != FUTURES and self.liq_wait[src] + n > LIQ_BACKLOG_MAX:
                self.event("DROPPED", f"the disk cannot keep up: {n} liquidation rows lost", src=src)
                rows = [x for x in rows if x[0] != src]
                del new[src]
        self.liq_wait += new

        def job():
            self.guard_thread(self.writer.add_liq, rows, final)
            self.loop.call_soon_threadsafe(self.liq_wait.subtract, new)
        self.pool.submit(job)

    def flush(self, close: bool) -> Future:
        """Hand the rows over; close: the minute is over, write it to files."""
        buf, self.buf = self.buf, {k: [] for k in SCHEMAS}
        self.came.update({k: len(rows) for k, rows in buf.items()})
        new = Counter({src: len(buf[f"{src}/depth"]) for src in BACKLOG_MAX})
        for src, n in new.items():                  # every source has a queue of its own: spot does not crowd out futures
            if self.backlog[src] + n > BACKLOG_MAX[src]:
                depth, snap = buf[f"{src}/depth"], buf[f"{src}/snap"]
                self.event("DROPPED", f"the disk cannot keep up: {n} book events and {len(snap)} snapshots lost", src=src)
                self.sources[src].trouble(Trouble.DISK_TOO_SLOW)
                depth.clear()
                snap.clear()
                new[src] = 0
                for p in self.sources[src].pairs.values():
                    self.sources[src].broken(p, "dropped")
        seg_us = None
        if close:
            seg_us, self.seg_us = self.seg_us, max(self.clock.ns() // 1000, self.seg_us + 1)
        self.backlog.update(new)
        if not self.saving:
            self.saved_at = self.now()
        self.saving += 1

        def job():
            ok = self.guard_thread(self.writer.add, buf, seg_us)
            self.loop.call_soon_threadsafe(done)
            return ok

        def done():
            self.backlog.subtract(new)
            self.saving -= 1
            self.saved_at = self.now()
        return self.pool.submit(job)

    # ---------------------------------------------------------------- exchange time
    async def sync_clock(self) -> None:
        """The offset to Binance time; all times of the recording follow it."""
        rtt, base = await self.main.server_time()
        rtt /= 1e6
        c = self.clock
        first, delta = c.rtt is None, (base - c.base) / 1e6
        # The connection is much worse than it recently was and the difference is within its accuracy: the earlier measurement
        # is better. Compared with the best recent one, not the latest: otherwise the tolerance would grow from step to step
        use = first or rtt <= 2 * min(c.rtts) or abs(delta) > rtt / 2
        c.rtts.append(rtt)
        if use:
            c.base, c.rtt = base, rtt
            if first:
                self.seg_us = c.ns() // 1000
        c.pc_diff = c.pc_diff_now()
        self.event("CONN_CLOCK_SYNC", f"REST: exchange - PC {-c.pc_diff:+.0f} ms, RTT {rtt:.0f} ms, "
                                      f"recording clock correction {delta:+.1f} ms{'' if use else ' (not applied)'}")

    async def clock_loop(self) -> None:
        failed = False
        while True:
            try:
                await self.sync_clock()
                failed, wait = False, 600
            except Exception as e:
                if not failed:
                    self.event("CONN_CLOCK_SYNC_FAIL", f"REST: {e!r}" + ("" if self.clock.rtt else "; using the PC clock for now"))
                    self.trouble(**explain(e))
                failed, wait = True, 5 if self.clock.rtt is None else 30
            until = self.now() + wait
            while self.now() < until:
                await asyncio.sleep(1)
                jump = self.clock.pc_diff_now() - self.clock.pc_diff
                if not failed and abs(jump) > 500:      # the Windows clock was set or the PC slept
                    self.event("CLOCK_JUMP", f"the PC clock moved by {jump:+.0f} ms, measuring exchange time again")
                    break

    # ---------------------------------------------------------------- life cycle
    async def run(self) -> State:
        """Record until finish() is called, then save everything. -> the final state."""
        self.pool.submit(self.guard_thread, self.writer.scan)   # receiving does not wait for it, writing comes after it
        self.pool.submit(self.guard_thread, self.writer.copy_format)
        for job in (self.tick_loop, self.clock_loop):
            self.main.start(job)
        for source in self.sources.values():
            source.start(source.begin)
        await self.stopping.wait()

        self.state = State.STOPPING
        await self.loop.run_in_executor(self.status_pool, self.write_status, self.status_text())
        tasks = [t for s in self.sources.values() for t in s.tasks]
        for t in tasks:
            t.cancel()
        await asyncio.wait(tasks, timeout=10)
        for conn in [c for s in self.sources.values() for line in s.lines for c in (line.cur, line.new) if c]:
            conn.ws.transport.abort()
        for source in self.sources.values():
            for new in [line.new for line in source.lines if line.new]:     # the old one will not catch up any more: record as is
                for sym in list(new.held):
                    source.release(new, sym)
            for p in source.pairs.values() if isinstance(source, Books) else ():
                if p.wait:
                    source.settle(p, False)
        self.suppressed()
        self.event("STOP", self.stop_detail)
        self.flush_liq(True)
        files = {k: self.writer.files[k] for k, rows in self.buf.items() if rows}
        ok = await asyncio.wrap_future(self.flush(True))
        if self.buf["events"]:                                  # what the writer thread itself reported
            ok &= await asyncio.wrap_future(self.flush(True))
        for _ in range(10):                                     # the disk did not accept it: a few more attempts
            if not self.writer.ready:
                break
            await asyncio.sleep(1)
            await self.loop.run_in_executor(self.pool, self.writer.save_ready)
        if (not ok or self.writer.ready or self.writer.liq or any(self.writer.parts.values()) or
                any(self.writer.files[k] == n for k, n in files.items())):      # there were rows but no file has appeared
            self.final_state = State.ERROR
            log.error("some of the data could not be written to disk")
        self.state = self.final_state
        for _ in range(20):                                     # the final status has to reach the file
            await self.loop.run_in_executor(self.status_pool, self.write_status, self.status_text())
            try:
                if json.loads((self.state_dir / "status.json").read_text(encoding="utf-8")).get("state") == self.state:
                    break
            except (OSError, ValueError):
                pass
            await asyncio.sleep(0.1)
        return self.state

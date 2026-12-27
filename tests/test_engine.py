"""The recorder in trouble: no internet, a disk that refuses or hangs, failing parts of its own. It has to go on, to say what is
wrong, and to save everything it can at the end.
"""
import asyncio
import json
from concurrent.futures import Future
from types import SimpleNamespace

import pytest
from exchange import START_MS, exact
from harness import SameThread

import reader
from recorder import config, engine, net, writer
from recorder.config import BYBIT, FUTURES, GB, OKX

SYM = "BTCUSDT"


def events(data, kind=None):
    df = reader.load_events(START_MS - 10 ** 8, START_MS + 10 ** 8, data)
    return df if kind is None else df[df["kind"] == kind]


def recorded_ids(data):
    return reader.load_depth(FUTURES, SYM, START_MS, START_MS + 10 ** 8, data)["u"].to_pylist()


def assert_complete(exchange, data):
    """Everything from the first recorded message to the last one is there, in order."""
    ids, sent = recorded_ids(data), [m.u for m in exchange.futures[SYM].log]
    assert ids
    assert sent[sent.index(ids[0]):sent.index(ids[-1]) + 1] == ids


def assert_books_right(exchange, data) -> list[int]:
    """-> the moments at which the book is unknown, apart from the very beginning and the very end."""
    m, unknown = exchange.futures[SYM], []
    for t, book in reader.replay(FUTURES, SYM, range(START_MS + 10_050, m.log[-1].E - 2000, 200), data):
        if book:
            assert exact(book) == m.book_at(t)
        else:
            unknown.append(t)
    return unknown


# ---------------------------------------------------------------------------------------------------- the network
async def test_start_without_internet_waits_for_it(recording, exchange):
    exchange.offline = True
    async with recording() as rec:
        await asyncio.sleep(60)
        status = rec.status()
        assert (status["state"], status["clock_known"], status["pairs_total"]) == ("starting", False, 0)
        assert status["error"]["code"] == "NO_INTERNET"
        exchange.offline = False
        await asyncio.sleep(30)
        status = rec.status()
        assert (status["state"], status["pairs_synced"]) == ("recording", 3)


async def test_internet_lost_for_two_minutes(recording, exchange, data):
    async with recording() as rec:
        await asyncio.sleep(20)
        exchange.offline = True
        for ws in exchange.sockets:
            ws.abort()
        await asyncio.sleep(120)
        status = rec.status()
        assert status["error"] == {"code": "NO_INTERNET", "action": "CONNECTING_AGAIN"}
        assert status["offline_s"] >= 118
        assert [(s["ok"], s["code"]) for s in status["sources"]][1:] == [(False, "NO_CONNECTION")] * 3
        exchange.offline = False
        await asyncio.sleep(40)
        status = rec.status()
        assert status["offline_s"] == 0
        assert [s["ok"] for s in status["sources"]] == [True] * 4
    unknown = assert_books_right(exchange, data)
    assert 118_000 < unknown[-1] - unknown[0] < 130_000
    assert len(events(data, "CONN_FAIL")) == len(rec.main.lines) + 3, "one line per connection, not one per attempt"


# ---------------------------------------------------------------------------------------------------- the disk
async def test_disk_that_refuses_for_two_minutes_costs_nothing(recording, exchange, data, monkeypatch):
    def refuse(*_, **__):
        raise OSError(28, "No space left on device")
    async with recording() as rec:
        await asyncio.sleep(30)
        with monkeypatch.context() as m:
            m.setattr(writer.pq, "write_table", refuse)
            await asyncio.sleep(120)
            status = rec.status()
            assert status["disk_bad"]
            assert status["error"] == {"code": "DISK_WRITE_FAILED", "action": "RETRYING"}
        await asyncio.sleep(70)
        assert not rec.status()["disk_bad"]
    assert_complete(exchange, data)
    assert assert_books_right(exchange, data) == []


async def test_disk_that_hangs_costs_the_overflow_and_the_gap_is_marked(recording, exchange, data, monkeypatch):
    class Hanging:
        def __init__(self):
            self.jobs = []

        def submit(self, *job):
            self.jobs.append(job)
            return Future()

    monkeypatch.setitem(config.BACKLOG_MAX, FUTURES, 150)
    async with recording() as rec:
        await asyncio.sleep(20)
        rec.pool = Hanging()
        await asyncio.sleep(40)
        assert rec.status()["disk_bad"]
        assert rec.status()["error"]["code"] == "DISK_TOO_SLOW"
        for fn, *args in rec.pool.jobs:
            fn(*args)
        rec.pool = SameThread()
        await asyncio.sleep(30)
        assert not rec.status()["disk_bad"]
    assert len(events(data, "DROPPED")) > 0
    unknown = assert_books_right(exchange, data)
    assert unknown
    assert unknown[-1] < exchange.ms() - 20_000


async def test_instrument_list_the_disk_has_refused_is_saved_later(recording, data, monkeypatch):
    def refuse(*_):
        raise OSError(28, "No space left on device")
    async with recording():
        with monkeypatch.context() as m:
            m.setattr(writer.Writer, "save_ref", refuse)
            await asyncio.sleep(40)
            assert not list(data.glob("*/instruments/*"))
        await asyncio.sleep(60)                         # it is not midnight yet, when the lists are requested anyway
        for source in reader.SOURCES:
            path, = data.glob(f"{source}/instruments/*")
            assert path.name < "2025-12-31T235830.csv", "the list is valid since it was received, not since it was saved"
            assert not reader.load_instruments(source, START_MS, data).empty
    assert set(events(data, "WRITE_ERROR")["source"]) == set(reader.SOURCES)


async def test_rows_that_do_not_become_files_are_noticed_whatever_the_cause(recording, data, monkeypatch):
    async with recording() as rec:
        await asyncio.sleep(65)
        monkeypatch.setattr(rec.writer, "add", lambda *_: None)     # no file and no error either
        await asyncio.sleep(170)
        assert not rec.status()["disk_bad"]
        await asyncio.sleep(30)
        status = rec.status()
        assert status["disk_bad"]
        assert [(s["ok"], s["code"]) for s in status["sources"]] == [
            (False, "PAIRS_LIVE"), (False, "NOT_SAVED"), (True, "LIQUIDATIONS"), (True, "LIQUIDATIONS")]
    assert rec.state == "error"


async def test_if_the_last_rows_cannot_be_saved_the_final_state_says_so(recording, data, monkeypatch):
    def refuse(*_, **__):
        raise OSError(28, "No space left on device")
    async with recording() as rec:
        await asyncio.sleep(20)
        monkeypatch.setattr(writer.pq, "write_table", refuse)
    status = json.loads((data / "_state" / "status.json").read_text(encoding="utf-8"))
    assert status["state"] == rec.state == "error"
    assert status["reason"] == {"code": "STOP_REQUESTED"}


async def test_low_disk_space_stops_the_recording(recording, data, monkeypatch):
    async with recording() as rec:
        await asyncio.sleep(20)
        monkeypatch.setattr(engine, "STOP_FREE_GB", 30)
        monkeypatch.setattr(engine.shutil, "disk_usage", lambda _: SimpleNamespace(free=int(29.84 * GB)))
        await asyncio.sleep(5)
        assert rec.stopping.is_set()
    assert rec.state == "disk"
    assert rec.reason == {"code": "DISK_LOW", "free_gb": 29.8, "limit_gb": 30}
    assert len(events(data, "DISK_LOW")) == 1


# ---------------------------------------------------------------------------------------------------- the recorder itself
async def test_failure_to_compute_the_status_does_not_touch_the_recording(recording, exchange, data):
    def broken(*_):
        raise ZeroDivisionError("in the status")
    async with recording() as rec:
        await asyncio.sleep(20)
        rec.main.problems = rec.sources[OKX].state = broken
        await asyncio.sleep(70)
        last = exchange.ms()
    assert rec.state == "stopped"
    assert_complete(exchange, data)
    assert last - reader.load_depth(FUTURES, SYM, START_MS, last, data)["E"].to_pylist()[-1] < 1500, "the last rows are saved too"
    errors = events(data, "ERROR")
    assert errors["source"].tolist() == [FUTURES], "journaled once, not every second"
    assert events(data)["kind"].iloc[-1] == "STOP"


async def test_source_that_cannot_be_shown_does_not_hide_the_others(recording, data):
    def broken(_):
        raise ZeroDivisionError("in the status")
    async with recording() as rec:
        await asyncio.sleep(20)
        rec.sources[OKX].state = broken
        await asyncio.sleep(5)
        assert [(s["ok"], s["code"]) for s in rec.status()["sources"]] == [
            (True, "PAIRS_LIVE"), (True, "PAIRS_LIVE"), (True, "LIQUIDATIONS"), (False, "STATUS_FAILED")]
    assert events(data, "ERROR")["source"].tolist() == [OKX]


async def test_failed_task_is_restarted_and_the_other_sources_do_not_notice(recording, exchange, data):
    async def broken(_):
        raise ZeroDivisionError("in the watchdog")
    async with recording() as rec:
        await asyncio.sleep(20)
        bybit = rec.sources[BYBIT]
        bybit.look = broken
        await asyncio.sleep(20)
        assert [(s["ok"], s["code"]) for s in rec.status()["sources"]][1:] == [
            (True, "PAIRS_LIVE"), (False, "TASK_FAILED"), (True, "LIQUIDATIONS")]
        del bybit.look
        await asyncio.sleep(90)
        assert [s["ok"] for s in rec.status()["sources"]] == [True] * 4
    assert set(events(data, "ERROR")["source"]) == {BYBIT}
    assert_complete(exchange, data)


async def test_status_file_held_by_another_program_does_not_hide_the_request_to_stop(recording, data):
    status = data / "_state" / "status.json"
    async with recording() as rec:
        await asyncio.sleep(5)
        with open(status, "rb") as reading:             # noqa: ASYNC230  Windows does not let anyone replace the file meanwhile
            assert reading.read(1) == b"{"
            (data / "_state" / "stop").write_text("another run")
            await asyncio.sleep(5)
            assert not rec.stopping.is_set(), "a late request to the previous run"
            (data / "_state" / "stop").write_text(rec.run_id)
            await asyncio.sleep(1.5)
            assert rec.stopping.is_set()
    assert json.loads(status.read_text(encoding="utf-8"))["state"] == "stopped"


async def test_pc_that_slept_does_not_drop_its_connections(recording, exchange, data):
    async with recording():
        await asyncio.sleep(20)
        asyncio.get_running_loop().elapsed += 50        # everything has stood still, including the tasks that watch for silence
        await asyncio.sleep(20)
    assert len(events(data, "STALL")) == 1
    assert events(data, "CONN_DISCONNECTED").empty
    assert_complete(exchange, data)


async def test_flood_of_events_is_counted_but_not_written(recording, data):
    async with recording() as rec:
        await asyncio.sleep(5)
        for i in range(1300):
            rec.event("MESSAGE_ERROR", str(i))
            rec.event("NOTICE", str(i), src=OKX)
            rec.event("GAP", str(i))                    # the journal of the main source is never cut
    counts = events(data)["kind"].value_counts()
    assert (counts["MESSAGE_ERROR"], counts["NOTICE"], counts["GAP"]) == (1000, 1000, 1300)
    suppressed = events(data, "SUPPRESSED")
    assert sorted(suppressed["source"]) == [FUTURES, OKX]
    assert all("300 more" in d for d in suppressed["detail"])


# ---------------------------------------------------------------------------------------------------- the clock
async def test_clock_measured_over_a_bad_line_does_not_replace_a_better_one():
    rec = SimpleNamespace(clock=net.Clock(), said=[], seg_us=0)
    rec.event = lambda kind, detail: rec.said.append(detail)
    base = rec.clock.base
    for rtt in (100, 190, 250, 700, 120):
        async def server_time(rtt=rtt):
            return rtt * 1_000_000, base + rtt * 10_000             # the difference is well within the accuracy
        rec.main = SimpleNamespace(server_time=server_time)
        await engine.Recorder.sync_clock(rec)
    assert ["(not applied)" not in detail for detail in rec.said] == [True, True, False, False, True]
    assert rec.clock.base == base + 1_200_000

    async def far_off():
        return 700_000_000, base + 900_000_000                      # nothing but a wrong clock explains this
    rec.main = SimpleNamespace(server_time=far_off)
    await engine.Recorder.sync_clock(rec)
    assert rec.clock.base == base + 900_000_000


@pytest.mark.parametrize("step", [-3600, 3600])
async def test_setting_the_clock_of_the_pc_does_not_move_the_time_of_the_recording(recording, exchange, data, monkeypatch, step):
    async with recording():
        await asyncio.sleep(20)
        wall = net.wall_ns
        monkeypatch.setattr(net, "wall_ns", lambda: wall() + step * 1_000_000_000)
        await asyncio.sleep(20)
    depth = reader.load_depth(FUTURES, SYM, START_MS, exchange.ms(), data).to_pandas()
    assert (depth["recv_ms"] - depth["E"]).between(119, 121).all()
    assert len(events(data, "CLOCK_JUMP")) == 1

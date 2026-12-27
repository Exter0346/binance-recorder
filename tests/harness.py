"""Runs the real recorder in a simulated world: exchanges from exchange.py and a clock that does not make anybody wait."""
import asyncio
import random
import selectors
from concurrent.futures import Future
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace

from exchange import LOOP_START, Exchange

from recorder import connection, engine, net, writer
from recorder.codes import StopReason
from recorder.sources import base, binance_futures, books

ROOT = Path(__file__).resolve().parent.parent
PC_CLOCK_ERROR_NS = -7_300_000_000      # the clock of the simulated PC is 7.3 s slow; not a trace of it may get into the data


class VirtualTimeLoop(asyncio.SelectorEventLoop):
    """Time stands still while there is something to do, and jumps to the next timer when there is not: minutes of a recording
    take a moment, and every run is the same."""
    LIMIT = 900         # s: no scenario is that long, so one that gets there is stuck

    def __init__(self):
        loop, self.elapsed = self, LOOP_START

        class Selector(selectors.DefaultSelector):
            def select(self, timeout=None):
                ready = super().select(0)
                if not ready:
                    if timeout is None or loop.elapsed > LOOP_START + loop.LIMIT:
                        raise RuntimeError("the scenario waits for something that will never happen")
                    loop.elapsed += timeout
                return ready
        super().__init__(Selector())
        self._clock_resolution = 1e-9

    def time(self) -> float:
        return self.elapsed


class SameThread:
    """Stands in for the thread that writes to disk: the job is done before submit() returns."""

    def __init__(self, *_):
        pass

    def submit(self, fn, *args) -> Future:
        future = Future()
        try:
            future.set_result(fn(*args))
        except Exception as e:
            future.set_exception(e)
        return future


def run_virtual(coro):
    with asyncio.Runner(loop_factory=VirtualTimeLoop) as runner:
        return runner.run(coro)


def plug_in(monkeypatch, exchange: Exchange, folder: Path) -> None:
    """Put the simulated exchange where the recorder meets the network, the clock and the disk of the PC."""
    random.seed(1)                                              # pauses between connection attempts are random
    monkeypatch.setattr(engine, "ThreadPoolExecutor", SameThread)
    for module in (base, books, binance_futures):
        monkeypatch.setattr(module, "ThreadPoolExecutor", lambda *_: exchange)
    monkeypatch.setattr(base, "fetch", exchange.fetch)
    monkeypatch.setattr(connection.websockets, "connect", exchange.connect)
    monkeypatch.setattr(net, "wall_ns", lambda: exchange.ns() + PC_CLOCK_ERROR_NS)
    monkeypatch.setattr(net, "time", SimpleNamespace(perf_counter_ns=exchange.perf_ns))
    monkeypatch.setattr(writer, "time", SimpleNamespace(monotonic=lambda: exchange.perf_ns() / 1e9))
    monkeypatch.setattr(writer.os, "fsync", lambda _: None)     # hundreds of files, and no power cuts in the simulation
    monkeypatch.setattr(engine, "STOP_FREE_GB", 0)              # the machine the tests run on may be short of space
    monkeypatch.setattr(binance_futures, "PAIRS_FILE", folder / "pairs.txt")
    (folder / "pairs.txt").write_text("BTCUSDT\nOLDUSDT  # gone\n1000pepeusdt, 币安人生USDT\n", encoding="utf-8")


def idle_recorder(exchange: Exchange, data: Path, count: int = 3) -> engine.Recorder:
    """A recorder that is not running: a test hands messages to its sources one by one. Its clock is set already."""
    rec = engine.Recorder(count, data)
    rec.clock.base = exchange.ns() - exchange.perf_ns()
    return rec


@asynccontextmanager
async def recording_of(exchange: Exchange, data: Path, count: int = 3):
    rec = engine.Recorder(count, data)
    markets, run = asyncio.create_task(exchange.run()), asyncio.create_task(rec.run())
    try:
        yield rec
    finally:
        rec.finish(StopReason.STOP_REQUESTED, "stop requested")
        await run
        markets.cancel()

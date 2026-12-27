"""Replacing a connection while recording: the new one is opened before the old one is closed.

The claim: nothing is lost, repeated or reordered, however late either connection is; and if that cannot be helped, because the
old one died with data on its way, the gap is marked and the book is unknown for exactly that long.

The whole recorder runs here. Every pair has a connection of its own.
"""
import asyncio

import pytest
from exchange import START_MS, exact

import reader
from recorder import connection
from recorder.config import FUTURES, SPOT, WS_MARKET, WS_SPOT
from recorder.sources import books

SYM = "BTCUSDT"


@pytest.fixture(autouse=True)
def one_pair_per_connection(monkeypatch):
    monkeypatch.setattr(books, "PAIRS_PER_CONN", 1)


class Recorded:
    """What a finished recording holds about one pair, next to what the exchange has sent."""

    def __init__(self, exchange, data, sym=SYM, source=FUTURES):
        self.market = (exchange.futures if source == FUTURES else exchange.spot)[sym]
        self.span = START_MS, self.market.log[-1].E + 60_000
        self.args = source, sym
        self.data = data
        self.depth = reader.load_depth(source, sym, *self.span, data).to_pandas()
        events = reader.load_events(*self.span, data)
        self.events = events[events["source"] == source]

    def sent(self) -> list[int]:
        """Numbers of all messages from the first to the last recorded one."""
        log, u = [m.u for m in self.market.log], self.depth["u"]
        return log[log.index(u.iloc[0]):log.index(u.iloc[-1]) + 1]

    def missing(self) -> list[int]:
        recorded = set(self.depth["u"])
        return [u for u in self.sent() if u not in recorded]

    def details(self, kind: str) -> list[str]:
        return self.events.loc[self.events["kind"] == kind, "detail"].tolist()

    def unknown_after_start(self) -> list[int]:
        """Moments without a book after it was known for the first time; all the books there are must be right. The moments lie between
        the steps of the market, for spot servers do not agree on the time of a message to the millisecond."""
        known, unknown = False, []
        for t, book in reader.replay(*self.args, range(self.span[0] + 50, int(self.depth["E"].iloc[-1]), 200), self.data):
            if book:
                assert exact(book) == self.market.book_at(t)
                known = True
            elif known:
                unknown.append(t)
        return unknown

    def assert_nothing_lost(self):
        assert self.depth["u"].tolist() == self.sent()
        assert not self.details("GAP")
        assert self.unknown_after_start() == []


async def second_connection(exchange, sym=SYM, **where):
    """Wait until the replacement is open. -> (the old connection, the new one)."""
    while len(exchange.books(sym, **where)) < 2:
        await asyncio.sleep(0.05)
    return exchange.books(sym, **where)


async def test_planned_rotation_loses_nothing(recording, exchange, data, monkeypatch):
    monkeypatch.setattr(connection, "ROTATE_S", 40)
    monkeypatch.setattr(connection, "ROTATE_STEP_S", 5)
    async with recording():
        await asyncio.sleep(75)
    for source, markets in ((FUTURES, exchange.futures), (SPOT, exchange.spot)):
        for sym in markets:
            r = Recorded(exchange, data, sym, source)
            r.assert_nothing_lost()
            rotations = r.details("CONN_ROTATED")
            assert len(rotations) >= len(markets)
            assert all(d.endswith("no loss") for d in rotations if d.startswith(("depth", "spot")))


async def test_mark_price_and_liquidations_are_not_repeated_by_a_rotation(recording, exchange, data, monkeypatch):
    monkeypatch.setattr(connection, "ROTATE_S", 40)
    monkeypatch.setattr(connection, "ROTATE_STEP_S", 1)
    async with recording():
        await asyncio.sleep(80)
        assert len([ws for ws in exchange.sockets if ws.url == WS_MARKET]) >= 4, "both connections must have been replaced"
    marks = reader.load_mark(SYM, START_MS, exchange.ms(), data=data)["E"].tolist()
    sent = [m["E"] for m in exchange.marks if m["s"] == SYM]
    assert marks == sent[sent.index(marks[0]):][:len(marks)]
    liquidations = reader.load_liquidations(FUTURES, START_MS, exchange.ms(), data=data)["T"].tolist()
    sent = [T for _, T, *_ in exchange.liquidations[FUTURES]]
    assert liquidations == sent[sent.index(liquidations[0]):][:len(liquidations)]


async def test_late_connection_is_replaced_and_catches_up_without_loss(recording, exchange, data):
    async with recording():
        await asyncio.sleep(20)
        exchange.books(SYM)[0].delay = 9
        old, new = await second_connection(exchange)
        await asyncio.sleep(30)
        assert not old.open
        assert new.open
    r = Recorded(exchange, data)
    r.assert_nothing_lost()
    assert len(r.details("LAG")) == 1
    # events that overtook the old connection have waited for it, but keep the time they really arrived at
    assert r.depth["recv_ms"].diff().min() < -5000
    assert (r.depth["recv_ms"] - r.depth["E"]).min() >= 119


async def test_old_connection_that_breaks_with_data_on_its_way_leaves_a_marked_gap(recording, exchange, data):
    async with recording():
        await asyncio.sleep(20)
        exchange.books(SYM)[0].delay = 9
        old, new = await second_connection(exchange)
        await asyncio.sleep(4)
        old.abort()
        await asyncio.sleep(30)
        assert exchange.books(SYM) == [new], "the replacement carries on alone"
    r = Recorded(exchange, data)
    missing, unknown = r.missing(), r.unknown_after_start()
    assert missing
    gap, = r.events[r.events["kind"] == "GAP"].to_dict("records")
    log = [m.u for m in r.market.log]
    assert log[log.index(gap["prev_u"]) + 1:log.index(gap["pu"]) + 1] == missing
    assert "the old one broke off" in r.details("CONN_ROTATED")[0]
    first_lost, last_lost = (next(m.E for m in r.market.log if m.u == u) for u in (missing[0], missing[-1]))
    assert abs(unknown[0] - first_lost) < 1000
    assert last_lost - 1000 < unknown[-1] < last_lost + 8000, "the next snapshot ends the uncertainty"


async def test_replacement_that_breaks_leaves_the_old_connection_at_work(recording, exchange, data):
    async with recording():
        await asyncio.sleep(20)
        exchange.books(SYM)[0].delay = 9
        old, new = await second_connection(exchange)
        await asyncio.sleep(3)
        new.abort()
        await asyncio.sleep(25)
        assert old.open
    r = Recorded(exchange, data)
    r.assert_nothing_lost()
    assert len(r.details("CONN_ROTATE_FAIL")) >= 1


async def test_what_a_broken_replacement_has_received_is_kept_if_the_old_one_breaks_too(recording, exchange, data):
    async with recording():
        await asyncio.sleep(20)
        exchange.books(SYM)[0].delay = 9
        old, new = await second_connection(exchange)
        opened = exchange.ms()
        await asyncio.sleep(3)
        new.abort()
        closed = exchange.ms()
        await asyncio.sleep(1)
        old.abort()
        await asyncio.sleep(20)
    r = Recorded(exchange, data)
    received = [m.u for m in r.market.log if opened < m.E < closed - 200]
    assert len(received) > 5
    assert set(received) <= set(r.depth["u"])
    assert r.missing()
    r.unknown_after_start()


async def test_refused_replacement_changes_nothing(recording, exchange, data, monkeypatch):
    monkeypatch.setattr(connection, "ROTATE_S", 40)
    async with recording():
        await asyncio.sleep(20)
        exchange.closed_to_new = True
        await asyncio.sleep(40)
    r = Recorded(exchange, data)
    r.assert_nothing_lost()
    assert r.details("CONN_ROTATE_FAIL")
    assert not r.details("CONN_DISCONNECTED")


async def test_events_waiting_for_a_stalled_connection_are_limited(recording, exchange, data, monkeypatch):
    monkeypatch.setattr(books, "HELD_MAX", 40)
    async with recording():
        await asyncio.sleep(20)
        exchange.books(SYM)[0].delay = 3000             # will never catch up
        old, _ = await second_connection(exchange)
        await asyncio.sleep(25)
        assert not old.open
    r = Recorded(exchange, data)
    assert len(r.details("GAP")) == 1
    assert "gap of about" in r.details("CONN_ROTATED")[0]
    assert len(r.unknown_after_start()) < 5 * 25


async def test_stopping_in_the_middle_of_a_replacement_saves_what_is_waiting(recording, exchange, data):
    async with recording():
        await asyncio.sleep(20)
        exchange.books(SYM)[0].delay = 9
        await second_connection(exchange)
        await asyncio.sleep(4)
        stopped = exchange.ms()
    r = Recorded(exchange, data)
    assert stopped - r.depth["E"].iloc[-1] < 1500, "the new connection was up to date"
    assert len(r.details("GAP")) == 1                   # between it and the late one


async def test_late_replacement_is_given_up(recording, exchange, data):
    """A new connection that is later than the old one is no help."""
    async with recording():
        await asyncio.sleep(20)
        exchange.books(SYM)[0].delay = 9
        _, new = await second_connection(exchange)
        new.delay = 60
        await asyncio.sleep(25)
        assert not new.open
        exchange.books(SYM)[0].delay = 0.12
        await asyncio.sleep(15)
    r = Recorded(exchange, data)
    r.assert_nothing_lost()
    assert any("is itself" in d for d in r.details("CONN_ROTATE_FAIL"))


async def test_if_most_connections_are_late_none_is_replaced(recording, exchange, data):
    """Then it is the line of the PC that is busy, and more connections would only add to the load."""
    async with recording():
        await asyncio.sleep(20)
        for sym in exchange.futures:
            exchange.books(sym)[0].delay = 9
        await asyncio.sleep(30)
        assert all(len(exchange.books(sym)) == 1 for sym in exchange.futures)
    r = Recorded(exchange, data)
    r.assert_nothing_lost()
    assert "not replacing" in r.details("LAG")[0]


async def test_connection_announced_to_close_is_replaced_in_time(recording, exchange, data):
    """Spot warns minutes before a server goes down: a notice, not a malformed book message."""
    async with recording():
        await asyncio.sleep(30)
        doomed = exchange.books(SYM, WS_SPOT)[0]
        doomed.deliver({"stream": "!serverShutdown", "data": {"e": "serverShutdown", "E": exchange.ms(), "T": exchange.ms() + 600_000}})
        await asyncio.sleep(20)
        assert not doomed.open
        assert len(exchange.books(SYM, WS_SPOT)) == 1
    r = Recorded(exchange, data, source=SPOT)
    r.assert_nothing_lost()
    assert len(r.details("NOTICE")) == 1
    assert not r.details("MESSAGE_ERROR")
    assert not r.details("CONN_DISCONNECTED")


async def test_broken_connection_is_reopened_and_the_gap_ends_with_a_snapshot(recording, exchange, data):
    async with recording():
        await asyncio.sleep(20)
        exchange.books(SYM)[0].abort()
        await asyncio.sleep(20)
    r = Recorded(exchange, data)
    unknown = r.unknown_after_start()
    assert r.missing()
    assert unknown[-1] - unknown[0] < 5000
    snaps = reader.load_snap(FUTURES, SYM, *r.span, data).to_pandas()
    assert snaps[["reason", "valid"]].values.tolist()[:2] == [["start", True], ["reconnect", True]]


async def test_connection_that_falls_silent_is_replaced(recording, exchange, data):
    async with recording():
        await asyncio.sleep(20)
        mute = exchange.books(SYM)[0]
        mute.delay = 10_000                             # open, but nothing comes any more
        await second_connection(exchange)
        replaced = exchange.ms()
        await asyncio.sleep(140)
        assert not mute.open
    r = Recorded(exchange, data)
    recorded = r.depth["u"].tolist()
    assert set(r.missing()) == {m.u for m in r.market.log if recorded[0] < m.u and m.E <= replaced} - set(recorded)
    assert len(r.details("GAP")) == 1
    r.unknown_after_start()


async def test_connections_that_fall_silent_together_are_reopened(recording, exchange, data):
    async with recording():
        await asyncio.sleep(20)
        mute = [exchange.books(sym)[0] for sym in exchange.futures]
        for ws in mute:
            ws.delay = 10_000
        await asyncio.sleep(60)
        assert not any(ws.open for ws in mute)
    r = Recorded(exchange, data)
    assert r.details("CONN_DISCONNECTED") == [f"depth{i}: silence" for i in (1, 2, 3)]
    assert r.unknown_after_start()[-1] < exchange.ms() - 15_000

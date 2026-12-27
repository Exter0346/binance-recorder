"""From exchange messages to a book rebuilt from files: it equals the exchange's own book or is admitted to be unknown.

Every scenario runs on both markets, because each has a chain rule of its own: on futures pu equals u of the previous message,
on spot U follows it by one.
"""
import asyncio
import json
import random
from decimal import Decimal
from types import SimpleNamespace

import pytest
from exchange import START_MS, Socket, exact
from harness import idle_recorder

import reader
from recorder.config import FUTURES, SPOT
from recorder.connection import Conn
from recorder.sources import books

both_markets = pytest.mark.parametrize("key", [FUTURES, SPOT])


class Feed:
    """One pair on one connection, message by message. Messages are numbered from 1; the exchange sends one every 100 ms."""

    def __init__(self, exchange, data, key: str):
        self.rec, self.data, self.key = idle_recorder(exchange, data, 1), data, key
        self.market = (exchange.futures if key == FUTURES else exchange.spot)["BTCUSDT"]
        self.source = self.rec.sources[key]
        self.source.open_books(["BTCUSDT"], "depth", "wss://test")
        self.pair = self.source.pairs["BTCUSDT"]
        self.exchange = exchange
        line = self.source.lines[0]
        line.cur = self.conn = Conn(line, Socket(exchange, line.url), None, self.source.now())
        self.conn.task = SimpleNamespace(done=lambda: False)

    async def make(self, n: int) -> list[dict]:
        """The exchange sends n messages; it is up to the test what becomes of them."""
        out = []
        for _ in range(n):
            await asyncio.sleep(0.1)
            out.append(self.market.change(self.exchange.ms()))
        return out

    def deliver(self, messages: list[dict]) -> None:
        for m in messages:
            self.source.on_depth(self.conn, json.dumps({"stream": "btcusdt@depth@100ms", "data": m}))

    async def play(self, n: int) -> None:
        self.deliver(await self.make(n))

    async def snapshot(self, **view) -> None:
        """Ask REST for a snapshot; view: see Market.snapshot()."""
        self.market.view = view
        await self.source.snapshot(self.pair, self.pair.need or "periodic", self.source.snap_request("BTCUSDT")[0])

    async def save(self) -> None:
        self.rec.flush(True)
        await asyncio.sleep(0)                          # what the writer has to say reaches the recorder
        self.rec.flush(True)

    async def known(self) -> list[int]:
        """Save, then rebuild the book after every message. -> numbers of the messages after which it is known; each such book is
        compared with the exchange's own."""
        await self.save()
        log, out = self.market.log[1:], []
        for n, (_, book) in enumerate(reader.replay(self.key, "BTCUSDT", [m.E + 50 for m in log], self.data), 1):
            if book:
                assert exact(book) == (log[n - 1].bids, log[n - 1].asks), f"a wrong book after message {n}"
                out.append(n)
        return out

    def load(self, what):
        return what(self.key, "BTCUSDT", START_MS, self.exchange.ms() + 60_000, self.data).to_pandas()

    def events(self, kind: str) -> list[dict]:
        rows = reader.load_events(START_MS, self.exchange.ms() + 60_000, self.data)
        return rows[rows["kind"] == kind].to_dict("records")

    def ids(self, *numbers: int) -> list[int]:
        return [self.market.log[n].u for n in numbers]


@pytest.fixture
def feed(exchange, data):
    return lambda key: Feed(exchange, data, key)


def numbers(first: int, last: int) -> list[int]:
    return list(range(first, last + 1))


@both_markets
async def test_book_equals_the_exchange_after_every_message(feed, key):
    f = feed(key)
    await f.play(3)
    await f.snapshot()
    await f.play(40)
    # the last message is the only one with nothing after it to prove that no later change was missed
    assert await f.known() == numbers(3, 42)
    assert f.load(reader.load_snap)["valid"].tolist() == [True]
    assert not f.events("GAP")


@both_markets
async def test_lost_message_makes_the_book_unknown_until_the_next_snapshot(feed, key):
    f = feed(key)
    await f.play(5)
    await f.snapshot()
    await f.play(5)
    await f.make(1)                                     # number 11 never arrives
    await f.play(5)
    await f.snapshot()
    await f.play(5)
    assert await f.known() == numbers(5, 9) + numbers(16, 20)
    assert f.load(reader.load_snap)[["reason", "valid"]].values.tolist() == [["start", True], ["gap", True]]
    gap, = f.events("GAP")
    assert [gap["prev_u"], gap["pu"], gap["u"]] == f.ids(10, 11, 12)


@both_markets
async def test_snapshot_ahead_of_the_stream_is_valid_once_the_stream_reaches_it(feed, key):
    f = feed(key)
    await f.play(3)
    on_the_way = await f.make(2)
    await f.snapshot()
    assert not f.pair.synced
    f.deliver(on_the_way)
    assert f.pair.synced
    await f.play(5)
    assert await f.known() == numbers(5, 9)


@both_markets
async def test_snapshot_ahead_of_the_stream_is_rejected_if_the_stream_breaks_before_reaching_it(feed, key):
    f = feed(key)
    await f.play(3)
    *_, last = await f.make(3)
    await f.snapshot(back=2)                            # as of message 4, which is lost together with 5
    f.deliver([last])
    await f.play(3)
    assert await f.known() == []
    await f.snapshot()
    await f.play(3)
    assert await f.known() == numbers(9, 11)
    assert f.load(reader.load_snap)["valid"].tolist() == [False, True]


@both_markets
async def test_snapshot_older_than_the_recording_is_rejected(feed, key):
    f = feed(key)
    await f.make(4)                                     # before we connected
    await f.play(3)
    await f.snapshot(back=5)
    await f.play(3)
    assert await f.known() == []
    assert f.pair.need, "another snapshot has to be requested"
    await f.snapshot()
    await f.play(3)
    assert await f.known() == numbers(10, 12)
    assert f.load(reader.load_snap)[["reason", "valid"]].values.tolist() == [["start", False], ["start", True]]


@both_markets
async def test_snapshot_behind_the_stream_reveals_the_book_from_its_own_moment(feed, key):
    f = feed(key)
    await f.play(10)
    await f.snapshot(back=6)
    await f.play(2)
    assert await f.known() == numbers(4, 11)


@both_markets
async def test_snapshot_right_before_the_first_message_is_enough(feed, key):
    f = feed(key)
    await f.make(2)
    await f.play(4)
    await f.snapshot(back=4)                            # contains exactly what precedes the first recorded message
    await f.play(1)
    assert await f.known() == numbers(3, 6)


@both_markets
@pytest.mark.parametrize("band, every", [("narrow", 120), ("wide", 300)])
async def test_snapshots_are_repeated_the_sooner_the_narrower_their_band(feed, key, monkeypatch, band, every):
    monkeypatch.setattr(books, "SNAP_EVERY_S", 300)     # 15 minutes are too long for a scenario
    f = feed(key)
    if band == "wide":                                  # orders at 2 % of the price; all the others are within 0.02 %
        _, _, bids, asks, _ = f.market.log[0]
        bids[f.market.price * Decimal("0.98")] = asks[f.market.price * Decimal("1.02")] = Decimal(1)
    job = asyncio.create_task(f.source.snap_loop())
    n = (2 * every + 30) // 5
    for _ in range(n):
        await asyncio.sleep(4.9)
        await f.play(1)
    job.cancel()
    assert await f.known() == numbers(1, n - 1)
    snaps = f.load(reader.load_snap)
    assert snaps[["reason", "valid"]].values.tolist() == [["start", True], ["periodic", True], ["periodic", True]]
    assert snaps["recv_ms"].diff().dropna().between(every * 1000, every * 1000 + 1000).all()


@both_markets
async def test_snapshot_taken_halfway_through_a_message(feed, key):
    f = feed(key)
    await f.play(6)
    await f.snapshot(back=2, halfway=True)
    await f.play(3)
    assert await f.known() == numbers(4, 8)


@both_markets
async def test_repeated_message_is_recorded_once(feed, key):
    f = feed(key)
    await f.play(2)
    await f.snapshot()
    again = await f.make(3)
    f.deliver([again[0], again[0], again[1], again[0], again[2], again[2]])
    await f.play(2)
    assert f.load(reader.load_depth).empty              # nothing is on disk before the minute is over
    assert await f.known() == numbers(2, 6)
    assert f.load(reader.load_depth)["u"].tolist() == f.ids(*numbers(1, 7))
    assert not f.events("GAP")


@both_markets
async def test_message_out_of_order_is_a_gap_and_does_not_get_into_the_file(feed, key):
    f = feed(key)
    await f.play(2)
    await f.snapshot()
    a, b, c = await f.make(3)
    f.deliver([a, c, b])
    await f.play(3)
    assert await f.known() == [2]                       # 3 is recorded, but nothing continues it
    assert f.load(reader.load_depth)["u"].tolist() == f.ids(1, 2, 3, 5, 6, 7, 8)
    assert len(f.events("GAP")) == 1


@both_markets
async def test_exchange_that_restarts_its_numbering_is_not_taken_for_repeats(feed, key):
    f = feed(key)
    await f.play(2)
    await f.snapshot()
    await f.play(2)
    f.market.u = 100
    await asyncio.sleep(2)
    await f.play(3)
    await f.snapshot()                                  # its number is smaller than everything recorded before the restart
    await f.play(3)
    assert await f.known() == [2, 3]
    assert f.load(reader.load_depth)["u"].tolist() == f.ids(*numbers(1, 10))
    assert f.load(reader.load_snap)["valid"].tolist() == [True, True]
    assert len(f.events("GAP")) == 1


@both_markets
async def test_price_and_quantity_steps_change_in_the_middle_of_a_recording(feed, key):
    f = feed(key)
    await f.play(3)
    await f.snapshot()
    await f.play(4)
    await f.save()
    f.market.pdp, f.market.qdp = f.market.pdp + 2, f.market.qdp - 1
    await f.play(4)
    await f.save()
    f.market.pdp, f.market.qdp = f.market.pdp - 2, f.market.qdp + 2
    await f.play(4)
    assert await f.known() == numbers(3, 14)
    assert f.load(reader.load_depth)["pdp"].nunique() > 1


@both_markets
async def test_number_too_big_for_the_file_goes_to_the_journal_whole(feed, key):
    f = feed(key)
    await f.play(2)
    await f.snapshot()
    await f.play(2)
    huge, = await f.make(1)
    huge["b"] = [["50000.0", "12345678901234567890.123"]]
    f.deliver([huge])
    await f.play(2)
    await f.save()
    assert f.pair.need == "overflow"
    await f.snapshot()
    await f.play(3)
    assert await f.known() == [2, 3, 7, 8, 9]
    raw, = f.events("RAW_DEPTH")
    stored = json.loads(raw["detail"].partition(": ")[2])
    assert raw["sym"] == "BTCUSDT"
    assert {k: stored[k] for k in huge} == huge


@both_markets
@pytest.mark.parametrize("seed", range(4))
async def test_random_losses_repeats_and_snapshots_never_produce_a_wrong_book(feed, key, seed):
    """known() compares every book with the exchange's. Besides, the book has to be known whenever it can be: from a snapshot on, as
    long as every message is there, up to the last one that has a successor."""
    f, rng = feed(key), random.Random(seed)
    recorded, snapshots, delayed = set(), [], []

    def deliver(numbered):
        for n, m in numbered:
            f.deliver([m])
            if n > max(recorded, default=0):            # an older one is a repeat or late, there is no place for it any more
                recorded.add(n)

    for n in range(1, 401):
        message, = await f.make(1)
        what = rng.random()
        if what < 0.02:
            continue                                    # lost
        if what < 0.06:
            delayed.append((n, message))                # late
            continue
        deliver([(n, message)] * (1 + (what > 0.95)))   # some come twice
        if delayed and rng.random() < 0.5:
            deliver(delayed)
            delayed.clear()
        if rng.random() < 0.15 and not f.pair.wait and f.pair.chain_pu is not None:
            position = rng.randint(max(snapshots[-1][0] if snapshots else 1, n - 6), n)
            halfway = rng.random() < 0.3 and f.market.log[position].message["U"] < f.market.log[position].u
            if (position, halfway) >= (snapshots or [(0, False)])[-1]:
                snapshots.append((position, halfway))
                await f.snapshot(back=n - position, halfway=halfway)

    def provable(n: int) -> bool:
        def whole(first):
            return first <= n and recorded.issuperset(range(first, n + 2))
        return any(whole(p) or whole(p + 1) and not halfway for p, halfway in snapshots)

    expected = [n for n in range(1, 401) if provable(n)]
    assert await f.known() == expected
    assert 50 < len(expected) < 395, "the scenario has to have both known and unknown stretches"
    assert f.load(reader.load_depth)["u"].tolist() == f.ids(*sorted(recorded))

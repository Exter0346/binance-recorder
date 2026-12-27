"""REST requests and a websocket over real sockets, though no further than localhost. The other tests simulate the network."""
import asyncio
import gzip
import http.client
import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import pytest
import websockets

from recorder import connection, net
from recorder.codes import Trouble
from recorder.engine import Recorder


class Stub(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    PAUSE = 0.3

    def do_GET(self):
        self.server.seen.append((self.client_address[1], self.path))
        if self.path == "/hang-up":
            self.connection.shutdown(socket.SHUT_RDWR)
            self.close_connection = True
            return
        body = b'{"path": "%s"}' % self.path.encode()
        packed = "gzip" in self.headers.get("Accept-Encoding", "")
        if packed:
            body = gzip.compress(body)
        self.send_response(429 if self.path == "/too-many" else 200)
        self.send_header("Content-Length", str(len(body)))
        if packed:
            self.send_header("Content-Encoding", "gzip")
        self.end_headers()
        self.wfile.flush()
        if self.path == "/slow-body":
            time.sleep(self.PAUSE)
        self.wfile.write(body)
        self.close_connection = self.path == "/last"            # without telling the client

    def log_message(self, *_):
        pass


@pytest.fixture
def stub(monkeypatch):
    server = ThreadingHTTPServer(("127.0.0.1", 0), Stub)
    server.seen, server.daemon_threads = [], True
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
    monkeypatch.setattr(net.http.client, "HTTPSConnection",
                        lambda host, timeout, context: http.client.HTTPConnection(*server.server_address, timeout=timeout))
    monkeypatch.setattr(net, "_local", threading.local())
    yield server
    for conn in net._local.__dict__.values():
        conn.close()
    server.shutdown()
    server.server_close()


def test_answer_is_received_when_its_body_is_in(stub):
    """The headers may come long before the body. The former tell the server's clock, the latter when the data became known."""
    r = net.fetch("exchange", "/slow-body")
    assert json.loads(r.body) == {"path": "/slow-body"}
    assert r.sent < r.answered < r.received
    assert (r.received - r.answered) / 1e9 > Stub.PAUSE / 2
    assert (r.answered - r.sent) / 1e9 < Stub.PAUSE / 2


def test_connection_is_reused_and_replaced_when_the_exchange_has_closed_it(stub):
    for path in ("/1", "/last", "/3"):
        assert json.loads(net.fetch("exchange", path).body) == {"path": path}
    first, second, third = (port for port, _ in stub.seen)
    assert first == second != third


def test_request_is_repeated_only_if_an_old_connection_may_be_to_blame(stub):
    with pytest.raises((http.client.HTTPException, OSError)):
        net.fetch("exchange", "/hang-up")
    assert [path for _, path in stub.seen] == ["/hang-up"]
    net.fetch("exchange", "/1")
    with pytest.raises((http.client.HTTPException, OSError)):
        net.fetch("exchange", "/hang-up")
    assert [path for _, path in stub.seen[2:]] == ["/hang-up"] * 2


def test_packed_answer_and_refusal(stub):
    assert json.loads(net.fetch("exchange", "/big", packed=True).body) == {"path": "/big"}
    assert net.fetch("exchange", "/too-many").status == 429


@pytest.mark.parametrize("error, message", [
    (socket.gaierror(11001, "getaddrinfo failed"), {"code": Trouble.NO_INTERNET}),
    (TimeoutError(), {"code": Trouble.EXCHANGE_TIMEOUT}),
    (ConnectionResetError(), {"code": Trouble.EXCHANGE_UNREACHABLE}),
    (net.RestError("x", status=451, body="not here"), {"code": Trouble.REQUEST_REFUSED, "status": 451, "body": "not here"}),
    (net.RestError("x", Trouble.INSTRUMENTS_EMPTY), {"code": Trouble.INSTRUMENTS_EMPTY}),
    (websockets.ConnectionClosedError(None, None), {"code": Trouble.CONNECTION_LOST}),
    (websockets.InvalidStatus(SimpleNamespace(status_code=503)), {"code": Trouble.CONNECTION_REFUSED, "status": 503}),
    (KeyError("x"), {"code": Trouble.UNEXPECTED_ERROR, "error": "KeyError: 'x'"})], ids=lambda x: type(x).__name__)
def test_error_becomes_a_code_with_parameters(error, message):
    assert net.explain(error) == message


def test_line_over_a_real_websocket(data, monkeypatch):
    """Subscribe, receive, notice that the server has closed, connect again, give a connection up, connect again."""
    monkeypatch.setattr(connection, "SSL", None)
    subscriptions = []

    async def exchange(ws):
        subscriptions.append(json.loads(await ws.recv()))
        await ws.send('{"result": null, "id": 1}')
        first = 10 * len(subscriptions)
        for u in (first + 1, first + 2):
            await ws.send(json.dumps({"stream": "x", "data": {"e": "depthUpdate", "E": u, "T": u, "s": "BTCUSDT", "U": u, "u": u, "pu": u - 1,
                                                              "b": [["1", "2"]], "a": []}}))
        if len(subscriptions) == 1:
            await ws.close(1001, "going away")
        await ws.wait_closed()

    async def scenario():
        async with websockets.serve(exchange, "127.0.0.1", 0) as server:
            rec = Recorder(1, data)
            port = server.sockets[0].getsockname()[1]
            rec.main.open_books(["BTCUSDT"], "depth", f"ws://127.0.0.1:{port}")
            line, = rec.main.lines
            running, rows = asyncio.create_task(line.run()), rec.buf["binance_futures/depth"]

            async def received(n):
                async with asyncio.timeout(10):
                    while len(rows) < n:
                        await asyncio.sleep(0.01)
            await received(4)
            line.cur.drop(Trouble.DATA_STOPPED, "silence")
            await received(6)
            running.cancel()
            line.cur.ws.transport.abort()
        return [d["u"] for _, _, d in rows], [(kind, detail) for _, _, _, kind, detail, *_ in rec.buf["events"]]

    ids, events = asyncio.run(scenario())
    assert ids == [11, 12, 21, 22, 31, 32]
    assert subscriptions == [{"method": "SUBSCRIBE", "params": ["btcusdt@depth@100ms"], "id": 1}] * 3
    assert [detail for kind, detail in events if kind == "CONN_DISCONNECTED"] == ["depth1: closed by the exchange (1001)", "depth1: silence"]
    assert [kind for kind, _ in events].count("GAP") == 2

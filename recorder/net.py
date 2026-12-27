"""The recording clock and REST requests."""
import gzip
import http.client
import socket
import ssl
import threading
import time
from collections import deque
from typing import NamedTuple

import websockets

from .codes import Trouble
from .config import RTT_HISTORY

SSL = ssl.create_default_context()
wall_ns = time.time_ns      # the Windows clock: only until the first measurement of exchange time, and to show how wrong it is


class RestError(Exception):
    """The exchange answered, but not with the data asked for. params are those of the code in status.json."""

    def __init__(self, text: str, code: Trouble = Trouble.REQUEST_REFUSED, **params):
        super().__init__(text)
        self.code, self.params = code, params
        self.status = params.get("status")              # HTTP status


NETWORK_ERRORS = OSError, RestError, http.client.HTTPException
FETCH_ERRORS = *NETWORK_ERRORS, LookupError, ValueError     # the same, or the answer is not what it should be


def explain(e: Exception) -> dict:
    """A connection error as a status.json message: a code and its parameters."""
    if isinstance(e, socket.gaierror):
        return dict(code=Trouble.NO_INTERNET)
    if isinstance(e, TimeoutError):
        return dict(code=Trouble.EXCHANGE_TIMEOUT)
    if isinstance(e, RestError):
        return dict(code=e.code, **e.params)
    if isinstance(e, websockets.ConnectionClosed):
        return dict(code=Trouble.CONNECTION_LOST)
    if isinstance(e, websockets.InvalidStatus):
        return dict(code=Trouble.CONNECTION_REFUSED, status=e.response.status_code)
    if isinstance(e, OSError):
        return dict(code=Trouble.EXCHANGE_UNREACHABLE)
    return dict(code=Trouble.UNEXPECTED_ERROR, error=f"{type(e).__name__}: {e}")


class Clock:
    """The single clock of the recording: a monotonic counter plus the offset to exchange time. Setting the Windows clock
    does not affect it."""

    def __init__(self):
        self.base = wall_ns() - time.perf_counter_ns()
        self.rtt = None                 # ms; None: exchange time not measured yet, running from the PC clock
        self.rtts = deque(maxlen=RTT_HISTORY)       # of all recent measurements, including those not applied
        self.pc_diff = 0.0              # PC clock minus exchange time, ms

    def ns(self) -> int:
        return time.perf_counter_ns() + self.base

    def ms(self) -> int:
        return (time.perf_counter_ns() + self.base) // 1_000_000

    def at(self, perf_ns: int) -> int:
        """A perf_counter_ns() reading as recording time, ms."""
        return (perf_ns + self.base) // 1_000_000

    def pc_diff_now(self) -> float:
        return (wall_ns() - self.ns()) / 1e6


class Response(NamedTuple):
    """An answer to a REST request; the times are perf_counter_ns() readings."""
    status: int
    headers: http.client.HTTPMessage
    body: bytes
    sent: int                           # just before the request
    answered: int                       # the headers are in: closest to the moment the server read its own clock
    received: int                       # the whole body is in: only now is the data known


_local = threading.local()


def fetch(host: str, path: str, packed: bool = False) -> Response:
    """GET over the persistent connection of the calling thread."""
    conns = _local.__dict__
    while True:
        conn, reused = conns.get(host), True
        if conn is None:
            conn, reused = http.client.HTTPSConnection(host, timeout=10, context=SSL), False
            conns[host] = conn
        try:
            if conn.sock is None:
                conn.connect()
            sent = time.perf_counter_ns()
            conn.request("GET", path, headers={"Accept-Encoding": "gzip"} if packed else {})
            r = conn.getresponse()
            answered = time.perf_counter_ns()
            body = r.read()
            received = time.perf_counter_ns()
            if r.headers.get("Content-Encoding") == "gzip":
                body = gzip.decompress(body)
            return Response(r.status, r.headers, body, sent, answered, received)
        except Exception:
            conn.close()
            conns.pop(host, None)
            if not reused:              # the exchange may have closed an old connection itself: then one attempt on a new one
                raise

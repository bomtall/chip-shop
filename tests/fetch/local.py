import threading
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, override

import httpx

from fryer.core.clock import FrozenClock
from fryer.core.declaration import Source
from fryer.fetch.located import Located, locate

if TYPE_CHECKING:
    from collections.abc import Generator, Mapping, Sequence

START = datetime(2026, 11, 1, 2, 0, tzinfo=UTC)
CSV = "text/csv"
DATA = b"id,price\n1,100000\n2,250000\n"
ROBOTS = "/robots.txt"


@dataclass(frozen=True, kw_only=True)
class Reply:
    status: int
    headers: Mapping[str, str] = field(default_factory=dict)
    body: bytes = b""


FILE = Reply(status=200, headers={"content-type": CSV}, body=DATA)
NOT_FOUND = Reply(status=404, headers={"content-type": "text/html"}, body=b"<p>no</p>")


@dataclass(frozen=True, kw_only=True)
class Seen:
    at: str
    user_agent: str
    method: str


class Routes:
    # Each place answers with its replies in turn, and with the last again once
    # they run out; anywhere else is a 404. Every request is remembered

    def __init__(self, *, replies: Mapping[str, Sequence[Reply]]) -> None:
        self.seen: list[Seen] = []
        self._replies = {at: list(each) for at, each in replies.items()}

    def answer(self, *, at: str, user_agent: str, method: str) -> Reply:
        self.seen.append(Seen(at=at, user_agent=user_agent, method=method))
        replies = self._replies.get(at, [NOT_FOUND])
        return replies.pop(0) if len(replies) > 1 else replies[0]

    def places(self) -> list[str]:
        return [seen.at for seen in self.seen]

    def downloads(self) -> list[str]:
        # The files fetched: not those only asked after, nor robots.txt
        return [
            seen.at
            for seen in self.seen
            if seen.method == "GET" and not seen.at.endswith(ROBOTS)
        ]


def mock_transport(*, routes: Routes) -> httpx.MockTransport:
    # Routes keyed by whole url, for hosts that need not exist
    def handle(request: httpx.Request) -> httpx.Response:
        reply = routes.answer(
            at=str(request.url),
            user_agent=request.headers["user-agent"],
            method=request.method,
        )
        return httpx.Response(reply.status, headers=reply.headers, content=reply.body)

    return httpx.MockTransport(handle)


@contextmanager
def local_server(*, routes: Routes) -> Generator[str]:
    # A real server on 127.0.0.1 in this process, routes keyed by path; yields
    # its base url
    server = ThreadingHTTPServer(("127.0.0.1", 0), _handler(routes=routes))
    # Checked often for shutdown, so each test's server stops at once
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.01}
    )
    thread.start()
    try:
        host, port = server.server_address[:2]
        yield f"http://{host!s}:{port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def _handler(*, routes: Routes) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            reply = routes.answer(
                at=self.path,
                user_agent=self.headers.get("user-agent", ""),
                method="GET",
            )
            self.send_response(reply.status)
            for name, value in reply.headers.items():
                self.send_header(name, value)
            # A reply may claim more than it sends, to break off part way
            if "content-length" not in reply.headers:
                self.send_header("content-length", str(len(reply.body)))
            self.end_headers()
            self.wfile.write(reply.body)

        @override
        def log_message(self, format: str, *args: object) -> None:
            pass

    return Handler


class Sleeper:
    # Waits by moving a frozen clock, and remembers each wait

    def __init__(self, *, clock: FrozenClock) -> None:
        self.clock = clock
        self.waits: list[timedelta] = []

    def __call__(self, *, duration: timedelta) -> None:
        self.waits.append(duration)
        self.clock.advance(by=duration)


def sleeper() -> Sleeper:
    return Sleeper(clock=FrozenClock(at=START))


def source(*, url: str, hosts: tuple[str, ...], obey_robots: bool) -> Source:
    return Source(
        fetch="http_file",
        url=url,
        hosts=hosts,
        terms="Synthetic test data",
        obey_robots=obey_robots,
        params={"media_type": CSV},
    )


def at(*, source: Source, key: str) -> Located:
    # A key of a source with a url, at that url with the key in it
    return locate(source=source, keys=None, key=key, listed=None, fetched=None)

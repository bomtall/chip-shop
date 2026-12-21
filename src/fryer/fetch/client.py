import os
import tempfile
from contextlib import contextmanager
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO, Self

import httpx

from fryer.fetch import headers
from fryer.fetch.errors import FetchError, TransientError
from fryer.fetch.hosts import declared_host, origin_of, redirected
from fryer.fetch.pace import Pacer
from fryer.fetch.retry import transient_status, with_retries
from fryer.fetch.robots import PATH, USER_AGENT, Robots
from fryer.fetch.speed import at_least
from fryer.store.fetch_record import Download

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator
    from types import TracebackType

    from fryer.core.clock import Clock
    from fryer.core.declaration import Source
    from fryer.fetch.policy import Policy
    from fryer.fetch.wait import Sleep

# As many as a browser follows before deciding a site is going round in circles
MOST_REDIRECTS = 5


class HttpClient:
    # The one way fryer reaches the network. One per run, so each host is paced
    # and its robots.txt read once, whichever sources share it

    def __init__(
        self,
        *,
        transport: httpx.BaseTransport,
        policy: Policy,
        clock: Clock,
        sleep: Sleep,
    ) -> None:
        self._http = httpx.Client(
            # Given a transport, httpx takes no proxy from the environment, which
            # would be a host that no source declares
            transport=transport,
            # Asked for as stored, so the bytes kept are the file the source holds
            headers={"user-agent": USER_AGENT, "accept-encoding": "identity"},
            # For each connect, read and write, so a large file is not cut off;
            # one that trickles in is caught by the policy's slowest instead
            timeout=policy.timeout.total_seconds(),
            # Each hop is checked against the declared hosts here instead
            follow_redirects=False,
        )
        self._policy = policy
        self._clock = clock
        self._sleep = sleep
        self._pacer = Pacer(clock=clock, sleep=sleep)
        self._robots: dict[str, Robots] = {}

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self._http.close()

    def download(
        self, *, url: str, source: Source, media_type: str, into: Path
    ) -> Download:
        # Into a new file in into, which is removed unless the whole of a 2xx
        # answer of the expected type arrived: an error page is never kept
        handle, name = tempfile.mkstemp(dir=into)
        path = Path(name)
        try:
            with os.fdopen(handle, "wb") as file:
                return with_retries(
                    attempt=lambda: self._attempt(
                        url=url,
                        source=source,
                        media_type=media_type,
                        path=path,
                        file=file,
                    ),
                    policy=self._policy,
                    sleep=self._sleep,
                )
        except BaseException:
            path.unlink(missing_ok=True)
            raise

    def _attempt(
        self,
        *,
        url: str,
        source: Source,
        media_type: str,
        path: Path,
        file: BinaryIO,
    ) -> Download:
        # A retry starts again from nothing, never appending to a broken body
        file.seek(0)
        file.truncate()
        obey = source.obey_robots
        with self._final(url=url, source=source, obey_robots=obey) as response:
            _check(response=response, media_type=media_type)
            fetched_at = self._clock.now()
            try:
                file.writelines(self._body(response=response))
            except httpx.DecodingError as error:
                # Compressed though asked not to be, and not even that properly
                msg = f"{response.url} sent a body that does not decode: {error}"
                raise FetchError(msg) from error
        if not file.tell():
            msg = f"{response.url} answered with no bytes"
            raise FetchError(msg)
        return Download(
            path=path,
            url=url,
            final_url=str(response.url),
            fetched_at=fetched_at,
            etag=response.headers.get("etag"),
            last_modified=headers.last_modified(
                value=response.headers.get("last-modified")
            ),
        )

    @contextmanager
    def _final(
        self, *, url: str, source: Source, obey_robots: bool
    ) -> Generator[httpx.Response]:
        # Follows redirects one hop at a time, each to a declared host
        for _ in range(MOST_REDIRECTS + 1):
            response = self._send(url=url, source=source, obey_robots=obey_robots)
            if not response.has_redirect_location:
                try:
                    yield response
                finally:
                    response.close()
                return
            response.close()
            url = redirected(url=url, location=response.headers["location"])
        msg = f"{url} was reached after more than {MOST_REDIRECTS} redirects"
        raise FetchError(msg)

    def _send(self, *, url: str, source: Source, obey_robots: bool) -> httpx.Response:
        host = declared_host(url=url, hosts=source.hosts)
        interval = self._policy.interval
        if obey_robots:
            robots = self._robots_for(url=url, source=source)
            if not robots.allows(url=url):
                msg = f"robots.txt refuses {url}"
                raise FetchError(msg)
            interval = robots.interval(
                at_least=interval, at_most=self._policy.longest_wait
            )
        self._pacer.wait(host=host, interval=interval)
        response = self._http.send(self._http.build_request("GET", url), stream=True)
        try:
            transient_status(response=response)
        except TransientError:
            response.close()
            raise
        return response

    def _robots_for(self, *, url: str, source: Source) -> Robots:
        origin = origin_of(url=url)
        # A transient failure here is retried with the download it is part of
        if origin not in self._robots:
            self._robots[origin] = self._read_robots(url=origin + PATH, source=source)
        return self._robots[origin]

    def _read_robots(self, *, url: str, source: Source) -> Robots:
        with self._final(url=url, source=source, obey_robots=False) as response:
            return Robots(
                status=response.status_code,
                text=b"".join(self._body(response=response)).decode(
                    "utf-8", errors="replace"
                ),
            )

    def _body(self, *, response: httpx.Response) -> Iterator[bytes]:
        # Each piece as it comes off the network, not gathered into larger
        # chunks first, so a trickle is measured while it is still running
        return at_least(
            chunks=response.iter_bytes(),
            url=str(response.url),
            policy=self._policy,
            clock=self._clock,
        )


def _check(*, response: httpx.Response, media_type: str) -> None:
    # Checked before a byte is written
    if not response.is_success:
        msg = f"{response.url} answered {response.status_code}"
        raise FetchError(msg)
    served = headers.media_type(value=response.headers.get("content-type"))
    if served != media_type.lower():
        msg = f"{response.url} served {served or 'no type'}, not {media_type}"
        raise FetchError(msg)

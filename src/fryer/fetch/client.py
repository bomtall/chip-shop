import os
import tempfile
from contextlib import contextmanager
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO, Self

import httpx

from fryer.fetch import headers
from fryer.fetch.errors import FetchError, TransientError
from fryer.fetch.hosts import declared_host, origin_of, recorded, redirected
from fryer.fetch.pace import Pacer
from fryer.fetch.probed import Probed
from fryer.fetch.retry import transient_status, with_retries
from fryer.fetch.robots import PATH, USER_AGENT, Robots, text_of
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


class Method(StrEnum):
    GET = "GET"
    # Asks what a GET would send, without the body, so a probe costs a request
    HEAD = "HEAD"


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

    @property
    def largest(self) -> int:
        # The most bytes one fetch may keep, however many requests it takes
        return self._policy.largest

    def download(
        self, *, url: str, source: Source, media_types: frozenset[str], into: Path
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
                        media_types=media_types,
                        path=path,
                        file=file,
                    ),
                    policy=self._policy,
                    sleep=self._sleep,
                )
        except BaseException:
            path.unlink(missing_ok=True)
            raise

    @property
    def clock(self) -> Clock:
        # The run's, for a fetch that asks for a file named by the month it is
        # asked in, so a test that freezes the run's clock freezes what it asks
        return self._clock

    def probe(self, *, url: str, source: Source) -> Probed:
        # Paced, retried and kept to the declared hosts and robots.txt as a
        # download is, each redirect followed with HEAD too
        return with_retries(
            attempt=lambda: self._probe(url=url, source=source),
            policy=self._policy,
            sleep=self._sleep,
        )

    def probe_if_present(self, *, url: str, source: Source) -> Probed | None:
        # As probe, for a file the source may not hold yet: None where it
        # answers 404, and any other failure fails as a probe's does
        return with_retries(
            attempt=lambda: self._probe_if_present(url=url, source=source),
            policy=self._policy,
            sleep=self._sleep,
        )

    def _probe(self, *, url: str, source: Source) -> Probed:
        with self._final(
            method=Method.HEAD, url=url, source=source, obey_robots=source.obey_robots
        ) as response:
            return _probed(response=response, url=url)

    def _probe_if_present(self, *, url: str, source: Source) -> Probed | None:
        with self._final(
            method=Method.HEAD, url=url, source=source, obey_robots=source.obey_robots
        ) as response:
            if response.status_code == httpx.codes.NOT_FOUND:
                return None
            return _probed(response=response, url=url)

    def _attempt(
        self,
        *,
        url: str,
        source: Source,
        media_types: frozenset[str],
        path: Path,
        file: BinaryIO,
    ) -> Download:
        # A retry starts again from nothing, never appending to a broken body
        file.seek(0)
        file.truncate()
        obey = source.obey_robots
        with self._final(
            method=Method.GET, url=url, source=source, obey_robots=obey
        ) as response:
            final_url = recorded(url=str(response.url), asked=url)
            _check(response=response, url=final_url, media_types=media_types)
            fetched_at = self._clock.now()
            file.writelines(self._body(response=response, url=final_url))
        if not file.tell():
            msg = f"{final_url} answered with no bytes"
            raise FetchError(msg)
        return Download(
            path=path,
            url=url,
            final_url=final_url,
            fetched_at=fetched_at,
            etag=response.headers.get("etag"),
            last_modified=headers.last_modified(
                value=response.headers.get("last-modified")
            ),
        )

    @contextmanager
    def _final(
        self, *, method: Method, url: str, source: Source, obey_robots: bool
    ) -> Generator[httpx.Response]:
        # Follows redirects one hop at a time, each to a declared host
        hop = url
        for _ in range(MOST_REDIRECTS + 1):
            response = self._send(
                method=method,
                url=hop,
                asked=url,
                source=source,
                obey_robots=obey_robots,
            )
            if not response.has_redirect_location:
                try:
                    yield response
                finally:
                    response.close()
                return
            response.close()
            hop = redirected(url=hop, location=response.headers["location"], asked=url)
        shown = recorded(url=hop, asked=url)
        msg = f"{shown} was reached after more than {MOST_REDIRECTS} redirects"
        raise FetchError(msg)

    def _send(
        self, *, method: Method, url: str, asked: str, source: Source, obey_robots: bool
    ) -> httpx.Response:
        # url is this hop, of a request for asked. A hop followed is named in
        # a failure only as recorded() shows it, as a link signed for a while
        # carries its credential in its query
        host = declared_host(url=url, asked=asked, hosts=source.hosts)
        shown = recorded(url=url, asked=asked)
        interval = self._policy.interval_for(host=host)
        if obey_robots:
            robots = self._robots_for(url=url, source=source)
            if not robots.allows(url=url):
                msg = f"robots.txt refuses {shown}"
                raise FetchError(msg)
            interval = robots.interval(
                at_least=interval, at_most=self._policy.longest_wait
            )
        self._pacer.wait(host=host, interval=interval)
        response = self._http.send(self._http.build_request(method, url), stream=True)
        try:
            transient_status(response=response, url=shown)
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
        with self._final(
            method=Method.GET, url=url, source=source, obey_robots=False
        ) as response:
            return Robots(
                status=response.status_code,
                text=text_of(
                    chunks=self._body(
                        response=response,
                        url=recorded(url=str(response.url), asked=url),
                    )
                ),
            )

    def _body(self, *, response: httpx.Response, url: str) -> Iterator[bytes]:
        # Each piece as it comes off the network, not gathered into larger
        # chunks first, so a trickle is measured while it is still running.
        # Its failures name the url as it may be shown
        return at_least(
            chunks=_at_most(
                chunks=_decoded(response=response, url=url),
                url=url,
                largest=self._policy.largest,
            ),
            url=url,
            policy=self._policy,
            clock=self._clock,
        )


def _probed(*, response: httpx.Response, url: str) -> Probed:
    # What a HEAD of url said of its file, refused unless it was a 2xx
    if not response.is_success:
        shown = recorded(url=str(response.url), asked=url)
        msg = f"{shown} answered {response.status_code}"
        raise FetchError(msg)
    return Probed(
        url=url,
        etag=response.headers.get("etag"),
        last_modified=headers.last_modified(
            value=response.headers.get("last-modified")
        ),
        size=headers.size(value=response.headers.get("content-length")),
    )


def _decoded(*, response: httpx.Response, url: str) -> Iterator[bytes]:
    # Compressed though asked not to be, and not even that properly, as a file
    # or a robots.txt may be: not transient, as it would come the same again
    try:
        yield from response.iter_bytes()
    except httpx.DecodingError as error:
        msg = f"{url} sent a body that does not decode: {error}"
        raise FetchError(msg) from error


def _at_most(*, chunks: Iterator[bytes], url: str, largest: int) -> Iterator[bytes]:
    # Counted as it arrives, not by what the host says it will send, which it
    # may leave out or get wrong. Not transient: a body too large once would be
    # too large again
    received = 0
    for chunk in chunks:
        received += len(chunk)
        if received > largest:
            msg = f"{url} sent more than {largest} bytes"
            raise FetchError(msg)
        yield chunk


def _check(*, response: httpx.Response, url: str, media_types: frozenset[str]) -> None:
    # Checked before a byte is written. A file may be served as any of several
    # types, as one bucket serves zips put there at different times
    if not response.is_success:
        msg = f"{url} answered {response.status_code}"
        raise FetchError(msg)
    served = headers.media_type(value=response.headers.get("content-type"))
    if served not in {each.lower() for each in media_types}:
        expected = " or ".join(sorted(media_types))
        msg = f"{url} served {served or 'no type'}, not {expected}"
        raise FetchError(msg)

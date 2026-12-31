from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, override

import httpx
import pytest

from fryer.fetch.client import MOST_REDIRECTS, HttpClient
from fryer.fetch.errors import FetchError
from fryer.fetch.policy import POLITE, Policy
from fryer.fetch.probed import Probed
from fryer.fetch.robots import LARGEST, USER_AGENT
from tests.fetch.local import (
    CSV,
    DATA,
    FILE,
    START,
    Reply,
    Routes,
    Sleeper,
    mock_transport,
    sleeper,
    source,
)

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from fryer.core.clock import FrozenClock
    from fryer.store.fetch_record import Download

FILES = "files.example.test"
MIRROR = "mirror.example.test"
ELSEWHERE = "elsewhere.example.test"
URL = f"https://{FILES}/data/a.csv"
ROBOTS = f"https://{FILES}/robots.txt"
SECOND = timedelta(seconds=1)
SLOWER = 2 * SECOND


def _moved(*, to: str) -> Reply:
    return Reply(status=301, headers={"location": to})


def _client(*, routes: Routes, sleep: Sleeper) -> HttpClient:
    return HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    )


def _download(
    *,
    client: HttpClient,
    url: str,
    hosts: tuple[str, ...],
    obey_robots: bool,
    into: Path,
) -> Download:
    return client.download(
        url=url,
        # The client goes by the source's hosts, not its url
        source=source(url=f"https://{hosts[0]}/", hosts=hosts, obey_robots=obey_robots),
        media_types=frozenset({CSV}),
        into=into,
    )


def _refusal(
    *, routes: Routes, hosts: tuple[str, ...], obey_robots: bool, into: Path
) -> str:
    # Why it was refused; nothing is left where the file would have been
    with (
        _client(routes=routes, sleep=sleeper()) as client,
        pytest.raises(FetchError) as raised,
    ):
        _download(
            client=client, url=URL, hosts=hosts, obey_robots=obey_robots, into=into
        )
    assert list(into.iterdir()) == []
    return str(raised.value)


def test_a_file_is_downloaded_with_what_the_source_says_of_it(tmp_path: Path) -> None:
    reply = Reply(
        status=200,
        headers={
            "content-type": "Text/CSV; charset=utf-8",
            "etag": '"v1"',
            "last-modified": "Fri, 30 Oct 2026 09:00:00 GMT",
        },
        body=DATA,
    )
    routes = Routes(replies={URL: [reply]})

    with _client(routes=routes, sleep=sleeper()) as client:
        download = _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=False, into=tmp_path
        )

    assert download.path.parent == tmp_path
    assert download.path.read_bytes() == DATA
    assert download.url == download.final_url == URL
    assert download.fetched_at == START
    assert download.etag == '"v1"'
    assert download.last_modified == datetime(2026, 10, 30, 9, 0, tzinfo=UTC)


def test_a_source_that_says_nothing_of_its_file_is_recorded_so(tmp_path: Path) -> None:
    routes = Routes(replies={URL: [FILE]})

    with _client(routes=routes, sleep=sleeper()) as client:
        download = _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=False, into=tmp_path
        )

    assert (download.etag, download.last_modified) == (None, None)


def test_every_request_says_who_is_asking_and_wants_the_bytes_as_stored(
    tmp_path: Path,
) -> None:
    seen: list[httpx.Headers] = []

    def handle(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers)
        return httpx.Response(200, headers={"content-type": CSV}, content=DATA)

    sleep = sleeper()
    with HttpClient(
        transport=httpx.MockTransport(handle),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=True, into=tmp_path
        )

    assert [headers["user-agent"] for headers in seen] == [USER_AGENT, USER_AGENT]
    assert [headers["accept-encoding"] for headers in seen] == ["identity"] * 2


@pytest.mark.parametrize(
    ("reply", "problem"),
    [
        (
            Reply(status=404, headers={"content-type": "text/html"}, body=b"<p>no</p>"),
            f"{URL} answered 404",
        ),
        (Reply(status=403, headers={"content-type": CSV}, body=DATA), "answered 403"),
        (
            Reply(status=200, headers={"content-type": "text/html"}, body=b"<p>no</p>"),
            f"{URL} served text/html, not text/csv",
        ),
        (Reply(status=200, body=DATA), "served no type, not text/csv"),
        (
            Reply(status=200, headers={"content-type": CSV}),
            f"{URL} answered with no bytes",
        ),
        (Reply(status=304, headers={"content-type": CSV}, body=DATA), "answered 304"),
    ],
    ids=[
        "an error page",
        "an error with the right type",
        "a page served as found",
        "no type",
        "no bytes",
        "a redirect with nowhere to go",
    ],
)
def test_an_answer_that_is_not_the_file_is_refused_and_not_kept(
    reply: Reply, problem: str, tmp_path: Path
) -> None:
    routes = Routes(replies={URL: [reply]})

    refusal = _refusal(routes=routes, hosts=(FILES,), obey_robots=False, into=tmp_path)

    assert problem in refusal
    assert routes.places() == [URL]


def test_a_busy_server_is_asked_again_after_a_wait(tmp_path: Path) -> None:
    busy = Reply(status=503, headers={"retry-after": "30"})
    routes = Routes(replies={URL: [busy, FILE]})
    sleep = sleeper()

    with _client(routes=routes, sleep=sleep) as client:
        download = _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=False, into=tmp_path
        )

    assert download.path.read_bytes() == DATA
    assert download.fetched_at == START + timedelta(seconds=30)
    assert routes.places() == [URL, URL]
    assert sleep.waits == [timedelta(seconds=30)]


def test_a_server_that_stays_down_is_given_up_on(tmp_path: Path) -> None:
    routes = Routes(replies={URL: [Reply(status=500)]})

    refusal = _refusal(routes=routes, hosts=(FILES,), obey_robots=False, into=tmp_path)

    assert f"gave up after 4 attempts: {URL} answered 500" in refusal
    assert routes.places() == [URL] * POLITE.attempts


def test_a_connection_that_fails_is_tried_again(tmp_path: Path) -> None:
    failures = [httpx.ConnectError("refused"), httpx.ReadTimeout("slow")]

    def handle(_: httpx.Request) -> httpx.Response:
        if failures:
            raise failures.pop(0)
        return httpx.Response(200, headers={"content-type": CSV}, content=DATA)

    sleep = sleeper()
    with HttpClient(
        transport=httpx.MockTransport(handle),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        download = _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=False, into=tmp_path
        )

    assert download.path.read_bytes() == DATA
    assert sleep.waits == [timedelta(seconds=5), timedelta(seconds=10)]


def test_a_redirect_to_another_declared_host_is_followed(tmp_path: Path) -> None:
    moved_to = f"http://{MIRROR}/data/a.csv"
    start = f"http://{FILES}/data/a.csv"
    routes = Routes(replies={start: [_moved(to=moved_to)], moved_to: [FILE]})

    with _client(routes=routes, sleep=sleeper()) as client:
        download = _download(
            client=client,
            url=start,
            hosts=(FILES, MIRROR),
            obey_robots=False,
            into=tmp_path,
        )

    assert download.path.read_bytes() == DATA
    # Where they were asked for, and where the bytes came from
    assert (download.url, download.final_url) == (start, moved_to)


def test_a_redirect_within_a_host_is_followed(tmp_path: Path) -> None:
    moved_to = f"https://{FILES}/data/b.csv"
    routes = Routes(replies={URL: [_moved(to="b.csv")], moved_to: [FILE]})

    with _client(routes=routes, sleep=sleeper()) as client:
        download = _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=False, into=tmp_path
        )

    assert (download.url, download.final_url) == (URL, moved_to)


def test_a_redirect_to_a_signed_link_is_recorded_without_its_signature(
    tmp_path: Path,
) -> None:
    start = f"https://{FILES}/downloads?area=GB"
    signed = f"https://{MIRROR}/data/a.zip?se=2026-12-24&sig=secret"
    routes = Routes(replies={start: [_moved(to=signed)], signed: [FILE]})

    with _client(routes=routes, sleep=sleeper()) as client:
        download = _download(
            client=client,
            url=start,
            hosts=(FILES, MIRROR),
            obey_robots=False,
            into=tmp_path,
        )

    # The link is followed as given, and kept, as the ledger is exported,
    # only as far as it names the file
    assert routes.places() == [start, signed]
    assert (download.url, download.final_url) == (start, f"https://{MIRROR}/data/a.zip")


@pytest.mark.parametrize(
    "moved_to",
    [f"https://tok:secret@{MIRROR}/data/a.csv", f"https://tok:secret@{FILES}/a.csv"],
    ids=["another declared host", "the same host"],
)
def test_a_redirect_to_a_url_with_a_password_is_refused_before_it_is_contacted(
    moved_to: str, tmp_path: Path
) -> None:
    routes = Routes(replies={URL: [_moved(to=moved_to)], moved_to: [FILE]})

    refusal = _refusal(
        routes=routes, hosts=(FILES, MIRROR), obey_robots=False, into=tmp_path
    )

    assert "names a user or password, which is never sent" in refusal
    assert "secret" not in refusal
    assert routes.places() == [URL]


@pytest.mark.parametrize(
    "reply",
    [
        Reply(status=403),
        Reply(status=200, headers={"content-type": "text/html"}, body=b"<p>no</p>"),
        Reply(status=200, headers={"content-type": CSV}),
    ],
    ids=["an error", "a page of another type", "no bytes"],
)
def test_a_signed_link_refused_is_named_without_its_signature(
    reply: Reply, tmp_path: Path
) -> None:
    signed = f"https://{MIRROR}/data/a.csv?sig=secret"
    routes = Routes(replies={URL: [_moved(to=signed)], signed: [reply]})

    refusal = _refusal(
        routes=routes, hosts=(FILES, MIRROR), obey_robots=False, into=tmp_path
    )

    assert f"https://{MIRROR}/data/a.csv " in refusal
    assert "secret" not in refusal


def test_a_signed_link_probed_and_refused_is_named_without_its_signature() -> None:
    signed = f"https://{MIRROR}/data/a.csv?sig=secret"
    routes = Routes(replies={URL: [_moved(to=signed)], signed: [Reply(status=403)]})

    with pytest.raises(FetchError) as raised:
        _probe(routes=routes, hosts=(FILES, MIRROR), obey_robots=False)

    assert f"https://{MIRROR}/data/a.csv answered 403" in str(raised.value)
    assert "secret" not in str(raised.value)


def test_a_signed_link_given_up_on_is_named_without_its_signature(
    tmp_path: Path,
) -> None:
    signed = f"https://{MIRROR}/data/a.csv?sig=secret"
    routes = Routes(
        replies={
            URL: [_moved(to=signed)] * POLITE.attempts,
            signed: [Reply(status=503)] * POLITE.attempts,
        }
    )

    refusal = _refusal(
        routes=routes, hosts=(FILES, MIRROR), obey_robots=False, into=tmp_path
    )

    assert f"https://{MIRROR}/data/a.csv answered 503" in refusal
    assert "secret" not in refusal


def test_a_signed_link_robots_txt_refuses_is_named_without_its_signature(
    tmp_path: Path,
) -> None:
    signed = f"https://{MIRROR}/data/a.csv?sig=secret"
    routes = Routes(
        replies={
            f"https://{FILES}/robots.txt": [Reply(status=404)],
            URL: [_moved(to=signed)],
            f"https://{MIRROR}/robots.txt": [
                Reply(
                    status=200,
                    headers={"content-type": "text/plain"},
                    body=b"User-agent: *\nDisallow: /\n",
                )
            ],
        }
    )

    refusal = _refusal(
        routes=routes, hosts=(FILES, MIRROR), obey_robots=True, into=tmp_path
    )

    assert f"robots.txt refuses https://{MIRROR}/data/a.csv" in refusal
    assert "secret" not in refusal


def test_a_redirect_to_an_undeclared_host_is_refused_before_it_is_contacted(
    tmp_path: Path,
) -> None:
    moved_to = f"https://{ELSEWHERE}/data/a.csv"
    routes = Routes(replies={URL: [_moved(to=moved_to)], moved_to: [FILE]})

    refusal = _refusal(routes=routes, hosts=(FILES,), obey_robots=False, into=tmp_path)

    assert f"is on {ELSEWHERE}, which the source does not declare" in refusal
    assert routes.places() == [URL]


def test_a_signed_link_to_an_undeclared_host_is_named_without_its_signature(
    tmp_path: Path,
) -> None:
    moved_to = f"https://{ELSEWHERE}/data/a.csv?sig=secret"
    routes = Routes(replies={URL: [_moved(to=moved_to)], moved_to: [FILE]})

    refusal = _refusal(routes=routes, hosts=(FILES,), obey_robots=False, into=tmp_path)

    assert f"https://{ELSEWHERE}/data/a.csv is on {ELSEWHERE}" in refusal
    assert "secret" not in refusal


def test_a_redirect_that_gives_up_https_is_refused(tmp_path: Path) -> None:
    moved_to = f"http://{FILES}/data/a.csv"
    routes = Routes(replies={URL: [_moved(to=moved_to)], moved_to: [FILE]})

    refusal = _refusal(routes=routes, hosts=(FILES,), obey_robots=False, into=tmp_path)

    assert "which gives up https" in refusal
    assert routes.places() == [URL]


def test_redirects_that_go_round_in_circles_are_given_up(tmp_path: Path) -> None:
    routes = Routes(replies={URL: [_moved(to=URL)]})

    refusal = _refusal(routes=routes, hosts=(FILES,), obey_robots=False, into=tmp_path)

    assert f"after more than {MOST_REDIRECTS} redirects" in refusal
    assert routes.places() == [URL] * (MOST_REDIRECTS + 1)


def test_a_signed_link_given_up_on_in_circles_is_named_without_its_signature(
    tmp_path: Path,
) -> None:
    signed = f"https://{FILES}/data/a.csv?sig=secret"
    routes = Routes(replies={URL: [_moved(to=signed)], signed: [_moved(to=signed)]})

    refusal = _refusal(routes=routes, hosts=(FILES,), obey_robots=False, into=tmp_path)

    assert (
        f"https://{FILES}/data/a.csv was reached after more than {MOST_REDIRECTS}"
        " redirects"
    ) in refusal
    assert "secret" not in refusal


def test_an_undeclared_host_is_never_contacted(tmp_path: Path) -> None:
    routes = Routes(replies={URL: [FILE]})

    refusal = _refusal(routes=routes, hosts=(MIRROR,), obey_robots=True, into=tmp_path)

    assert f"is on {FILES}, which the source does not declare" in refusal
    assert routes.places() == []


def test_robots_txt_is_read_before_the_file(tmp_path: Path) -> None:
    robots = Reply(status=200, body=b"User-agent: *\nAllow: /\n")
    routes = Routes(replies={ROBOTS: [robots], URL: [FILE]})

    with _client(routes=routes, sleep=sleeper()) as client:
        _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=True, into=tmp_path
        )

    assert routes.places() == [ROBOTS, URL]


def test_a_file_robots_txt_refuses_is_never_asked_for(tmp_path: Path) -> None:
    robots = Reply(status=200, body=b"User-agent: *\nDisallow: /data/\n")
    routes = Routes(replies={ROBOTS: [robots], URL: [FILE]})

    refusal = _refusal(routes=routes, hosts=(FILES,), obey_robots=True, into=tmp_path)

    assert f"robots.txt refuses {URL}" in refusal
    assert routes.places() == [ROBOTS]


def test_a_rule_past_what_robots_txt_is_read_to_is_not_followed(
    tmp_path: Path,
) -> None:
    padding = b"#" * LARGEST + b"\n"
    robots = Reply(status=200, body=b"User-agent: *\n" + padding + b"Disallow: /\n")
    routes = Routes(replies={ROBOTS: [robots], URL: [FILE]})

    with _client(routes=routes, sleep=sleeper()) as client:
        _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=True, into=tmp_path
        )

    assert routes.places() == [ROBOTS, URL]


def test_a_source_that_may_ignore_robots_txt_never_reads_it(tmp_path: Path) -> None:
    robots = Reply(status=200, body=b"User-agent: *\nDisallow: /\n")
    routes = Routes(replies={ROBOTS: [robots], URL: [FILE]})

    with _client(routes=routes, sleep=sleeper()) as client:
        _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=False, into=tmp_path
        )

    assert routes.places() == [URL]


def test_robots_txt_that_stays_down_refuses_the_file(tmp_path: Path) -> None:
    routes = Routes(replies={ROBOTS: [Reply(status=503)], URL: [FILE]})

    refusal = _refusal(routes=routes, hosts=(FILES,), obey_robots=True, into=tmp_path)

    assert f"gave up after 4 attempts: {ROBOTS} answered 503" in refusal
    assert routes.places() == [ROBOTS] * POLITE.attempts


def test_robots_txt_is_read_once_for_each_origin(tmp_path: Path) -> None:
    other = f"https://{FILES}/data/b.csv"
    routes = Routes(replies={URL: [FILE], other: [FILE]})

    with _client(routes=routes, sleep=sleeper()) as client:
        for url in (URL, other):
            _download(
                client=client, url=url, hosts=(FILES,), obey_robots=True, into=tmp_path
            )

    assert routes.places() == [ROBOTS, URL, other]


def test_robots_txt_of_where_a_redirect_leads_is_honoured(tmp_path: Path) -> None:
    moved_to = f"https://{MIRROR}/data/a.csv"
    robots = Reply(status=200, body=b"User-agent: *\nDisallow: /\n")
    routes = Routes(
        replies={
            URL: [_moved(to=moved_to)],
            f"https://{MIRROR}/robots.txt": [robots],
            moved_to: [FILE],
        }
    )

    refusal = _refusal(
        routes=routes, hosts=(FILES, MIRROR), obey_robots=True, into=tmp_path
    )

    assert f"robots.txt refuses {moved_to}" in refusal
    assert moved_to not in routes.places()


def test_robots_txt_that_redirects_is_followed(tmp_path: Path) -> None:
    moved_to = f"https://{MIRROR}/robots.txt"
    robots = Reply(status=200, body=b"User-agent: *\nDisallow: /\n")
    routes = Routes(replies={ROBOTS: [_moved(to=moved_to)], moved_to: [robots]})

    refusal = _refusal(
        routes=routes, hosts=(FILES, MIRROR), obey_robots=True, into=tmp_path
    )

    assert f"robots.txt refuses {URL}" in refusal
    assert routes.places() == [ROBOTS, moved_to]


def test_requests_to_one_host_are_spaced(tmp_path: Path) -> None:
    routes = Routes(replies={URL: [FILE]})
    sleep = sleeper()

    with _client(routes=routes, sleep=sleep) as client:
        first = _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=True, into=tmp_path
        )
        second = _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=True, into=tmp_path
        )

    # robots.txt, then each file a second after the request before it
    assert sleep.waits == [SECOND, SECOND]
    assert second.fetched_at - first.fetched_at == SECOND
    assert first.path != second.path


def test_a_crawl_delay_spaces_requests_further(tmp_path: Path) -> None:
    robots = Reply(status=200, body=b"User-agent: *\nCrawl-delay: 10\n")
    routes = Routes(replies={ROBOTS: [robots], URL: [FILE]})
    sleep = sleeper()

    with _client(routes=routes, sleep=sleep) as client:
        _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=True, into=tmp_path
        )

    assert sleep.waits == [timedelta(seconds=10)]


def _slowed(*, routes: Routes, sleep: Sleeper) -> HttpClient:
    # FILES paced as the ONS's site is, every other host at the run's interval
    return HttpClient(
        transport=mock_transport(routes=routes),
        policy=Policy.model_validate(POLITE.model_dump() | {"slower": {FILES: SLOWER}}),
        clock=sleep.clock,
        sleep=sleep,
    )


def test_a_slower_host_is_spaced_by_its_interval_whichever_source_asks(
    tmp_path: Path,
) -> None:
    on_mirror = f"https://{MIRROR}/data/a.csv"
    routes = Routes(replies={URL: [FILE], on_mirror: [FILE]})
    sleep = sleeper()

    with _slowed(routes=routes, sleep=sleep) as client:
        for hosts in ((FILES,), (MIRROR, FILES)):
            _download(
                client=client, url=URL, hosts=hosts, obey_robots=False, into=tmp_path
            )
        for _ in range(2):
            _download(
                client=client,
                url=on_mirror,
                hosts=(MIRROR,),
                obey_robots=False,
                into=tmp_path,
            )

    # The second file from FILES waits out its host's interval, though another
    # source asked for it; the second from MIRROR only the run's
    assert sleep.waits == [SLOWER, SECOND]


@pytest.mark.parametrize(("delay", "spaced"), [(1, SLOWER), (3, 3 * SECOND)])
def test_a_crawl_delay_only_lengthens_a_slower_hosts_interval(
    tmp_path: Path, delay: int, spaced: timedelta
) -> None:
    robots = Reply(status=200, body=f"User-agent: *\nCrawl-delay: {delay}\n".encode())
    routes = Routes(replies={ROBOTS: [robots], URL: [FILE]})
    sleep = sleeper()

    with _slowed(routes=routes, sleep=sleep) as client:
        _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=True, into=tmp_path
        )

    # robots.txt, then the file, at least the host's interval after it
    assert sleep.waits == [spaced]


def test_a_crawl_delay_longer_than_a_run_waits_is_given_up_on(tmp_path: Path) -> None:
    robots = Reply(status=200, body=b"User-agent: *\nCrawl-delay: 2592000\n")
    routes = Routes(replies={ROBOTS: [robots], URL: [FILE]})
    sleep = sleeper()

    with (
        _client(routes=routes, sleep=sleep) as client,
        pytest.raises(FetchError) as raised,
    ):
        _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=True, into=tmp_path
        )

    assert "robots.txt asks for 2592000 seconds" in str(raised.value)
    assert routes.places() == [ROBOTS]
    assert sleep.waits == []
    assert list(tmp_path.iterdir()) == []


def test_robots_txt_a_bucket_will_not_show_allows_everything(tmp_path: Path) -> None:
    # What a storage bucket that cannot be listed answers for a file it lacks
    denied = Reply(status=403, body=b"<Error><Code>AccessDenied</Code></Error>")
    routes = Routes(replies={ROBOTS: [denied], URL: [FILE]})

    with _client(routes=routes, sleep=sleeper()) as client:
        download = _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=True, into=tmp_path
        )

    assert download.path.read_bytes() == DATA
    assert routes.places() == [ROBOTS, URL]


def test_a_wait_too_long_to_hold_is_given_up_on(tmp_path: Path) -> None:
    busy = Reply(status=503, headers={"retry-after": "9" * 20})
    routes = Routes(replies={URL: [busy, FILE]})

    refusal = _refusal(routes=routes, hosts=(FILES,), obey_robots=False, into=tmp_path)

    assert "longer than the policy allows" in refusal
    assert routes.places() == [URL]


def test_a_redirect_to_a_malformed_url_is_refused(tmp_path: Path) -> None:
    routes = Routes(replies={URL: [_moved(to="https://[bad/")]})

    refusal = _refusal(routes=routes, hosts=(FILES,), obey_robots=False, into=tmp_path)

    assert f"{URL} redirects to what is not a url" in refusal
    assert routes.places() == [URL]


def test_a_media_type_is_matched_whatever_its_case(tmp_path: Path) -> None:
    routes = Routes(replies={URL: [FILE]})

    with _client(routes=routes, sleep=sleeper()) as client:
        download = client.download(
            url=URL,
            source=source(url=URL, hosts=(FILES,), obey_robots=False),
            media_types=frozenset({"Text/CSV"}),
            into=tmp_path,
        )

    assert download.path.read_bytes() == DATA


def test_a_body_that_does_not_decode_is_refused(tmp_path: Path) -> None:
    def handle(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"content-type": CSV, "content-encoding": "gzip"},
            stream=httpx.ByteStream(DATA),
        )

    sleep = sleeper()
    with (
        HttpClient(
            transport=httpx.MockTransport(handle),
            policy=POLITE,
            clock=sleep.clock,
            sleep=sleep,
        ) as client,
        pytest.raises(FetchError) as raised,
    ):
        _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=False, into=tmp_path
        )

    assert f"{URL} sent a body that does not decode" in str(raised.value)
    assert list(tmp_path.iterdir()) == []


def test_a_robots_txt_that_does_not_decode_is_refused(tmp_path: Path) -> None:
    def handle(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == ROBOTS
        return httpx.Response(
            200,
            headers={"content-type": "text/plain", "content-encoding": "gzip"},
            stream=httpx.ByteStream(b"User-agent: *"),
        )

    sleep = sleeper()
    with (
        HttpClient(
            transport=httpx.MockTransport(handle),
            policy=POLITE,
            clock=sleep.clock,
            sleep=sleep,
        ) as client,
        pytest.raises(FetchError) as raised,
    ):
        _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=True, into=tmp_path
        )

    assert f"{ROBOTS} sent a body that does not decode" in str(raised.value)
    assert list(tmp_path.iterdir()) == []


def _limited(*, largest: int, routes: Routes) -> HttpClient:
    sleep = sleeper()
    return HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE.model_copy(update={"largest": largest}),
        clock=sleep.clock,
        sleep=sleep,
    )


def test_a_body_as_large_as_allowed_is_kept(tmp_path: Path) -> None:
    routes = Routes(replies={URL: [FILE]})

    with _limited(largest=len(DATA), routes=routes) as client:
        download = _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=False, into=tmp_path
        )

    assert download.path.read_bytes() == DATA


def test_a_body_larger_than_allowed_is_refused_and_not_kept(tmp_path: Path) -> None:
    # Once, not retried: a body too large is too large again
    routes = Routes(replies={URL: [FILE]})

    with (
        _limited(largest=len(DATA) - 1, routes=routes) as client,
        pytest.raises(FetchError) as raised,
    ):
        _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=False, into=tmp_path
        )

    assert f"{URL} sent more than {len(DATA) - 1} bytes" in str(raised.value)
    assert list(tmp_path.iterdir()) == []
    assert routes.places() == [URL]


class Closing(httpx.SyncByteStream):
    # A body that remembers being closed, so a dropped connection shows

    def __init__(self) -> None:
        self.closed = False

    @override
    def __iter__(self) -> Iterator[bytes]:
        yield b""

    @override
    def close(self) -> None:
        self.closed = True


def test_a_busy_answer_is_closed_before_asking_again(tmp_path: Path) -> None:
    busy = Closing()
    answers = [httpx.Response(503, stream=busy)]

    def handle(_: httpx.Request) -> httpx.Response:
        if answers:
            return answers.pop(0)
        return httpx.Response(200, headers={"content-type": CSV}, content=DATA)

    sleep = sleeper()
    with HttpClient(
        transport=httpx.MockTransport(handle),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=False, into=tmp_path
        )

    assert busy.closed


class Trickle(httpx.SyncByteStream):
    # A byte a second for an hour: a transfer that never stops, so no read
    # times out, but is far too slow to wait for. Each byte sent is counted

    def __init__(self, *, clock: FrozenClock) -> None:
        self._clock = clock
        self.sent = 0

    @override
    def __iter__(self) -> Iterator[bytes]:
        for _ in range(3600):
            self._clock.advance(by=SECOND)
            self.sent += 1
            yield b"x"


# Broken off as the first minute is passed, not once the hour is over
BROKEN_OFF = 61


def _trickles(*, sleep: Sleeper, count: int) -> list[Trickle]:
    return [Trickle(clock=sleep.clock) for _ in range(count)]


def _trickling(
    *, sleep: Sleeper, trickles: list[Trickle], at: str, then: bytes
) -> HttpClient:
    # at answers with each trickle in turn, then with then; anywhere else
    # answers with the file
    slow = list(trickles)

    def handle(request: httpx.Request) -> httpx.Response:
        if str(request.url) != at:
            return httpx.Response(200, headers={"content-type": CSV}, content=DATA)
        if slow:
            return httpx.Response(
                200, headers={"content-type": CSV}, stream=slow.pop(0)
            )
        return httpx.Response(200, headers={"content-type": CSV}, content=then)

    return HttpClient(
        transport=httpx.MockTransport(handle),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    )


def test_a_download_too_slow_to_wait_for_is_started_again(tmp_path: Path) -> None:
    sleep = sleeper()
    trickles = _trickles(sleep=sleep, count=1)

    with _trickling(sleep=sleep, trickles=trickles, at=URL, then=DATA) as client:
        download = _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=False, into=tmp_path
        )

    assert download.path.read_bytes() == DATA
    assert sleep.waits == [timedelta(seconds=5)]
    assert [trickle.sent for trickle in trickles] == [BROKEN_OFF]


def test_a_download_that_stays_too_slow_is_given_up_on(tmp_path: Path) -> None:
    sleep = sleeper()
    trickles = _trickles(sleep=sleep, count=POLITE.attempts)

    with (
        _trickling(sleep=sleep, trickles=trickles, at=URL, then=DATA) as client,
        pytest.raises(FetchError) as raised,
    ):
        _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=False, into=tmp_path
        )

    assert "gave up after 4 attempts" in str(raised.value)
    assert "fewer than 10000 a second" in str(raised.value)
    assert list(tmp_path.iterdir()) == []
    assert [trickle.sent for trickle in trickles] == [BROKEN_OFF] * POLITE.attempts


def test_robots_txt_too_slow_to_wait_for_is_read_again(tmp_path: Path) -> None:
    sleep = sleeper()
    trickles = _trickles(sleep=sleep, count=1)
    allow = b"User-agent: *\nAllow: /\n"

    with _trickling(sleep=sleep, trickles=trickles, at=ROBOTS, then=allow) as client:
        download = _download(
            client=client, url=URL, hosts=(FILES,), obey_robots=True, into=tmp_path
        )

    assert download.path.read_bytes() == DATA
    assert sleep.waits == [timedelta(seconds=5), SECOND]
    assert [trickle.sent for trickle in trickles] == [BROKEN_OFF]


def _probe(*, routes: Routes, hosts: tuple[str, ...], obey_robots: bool) -> Probed:
    with _client(routes=routes, sleep=sleeper()) as client:
        return client.probe(
            url=URL,
            source=source(
                url=f"https://{hosts[0]}/", hosts=hosts, obey_robots=obey_robots
            ),
        )


def test_a_probe_asks_with_head_what_the_source_says_of_its_file() -> None:
    moved_to = f"https://{MIRROR}/data/a.csv"
    said = Reply(
        status=200,
        headers={
            "content-type": CSV,
            "etag": '"v2"',
            "last-modified": "Fri, 30 Oct 2026 09:00:00 GMT",
            "content-length": "2048",
        },
    )
    routes = Routes(replies={URL: [_moved(to=moved_to)], moved_to: [said]})

    probed = _probe(routes=routes, hosts=(FILES, MIRROR), obey_robots=False)

    assert probed == Probed(
        url=URL,
        etag='"v2"',
        last_modified=datetime(2026, 10, 30, 9, 0, tzinfo=UTC),
        size=2048,
    )
    # Each hop asked with HEAD, so no body is sent
    assert [(seen.method, seen.at) for seen in routes.seen] == [
        ("HEAD", URL),
        ("HEAD", moved_to),
    ]


def test_a_probe_of_a_source_that_says_nothing_says_nothing() -> None:
    def handle(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"content-type": CSV})

    sleep = sleeper()
    with HttpClient(
        transport=httpx.MockTransport(handle),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        probed = client.probe(
            url=URL,
            source=source(url=f"https://{FILES}/", hosts=(FILES,), obey_robots=False),
        )

    assert (probed.etag, probed.last_modified, probed.size) == (None, None, None)


def test_a_probe_keeps_to_robots_txt_and_the_declared_hosts() -> None:
    robots = Reply(status=200, body=b"User-agent: *\nDisallow: /data/\n")
    refused = Routes(replies={ROBOTS: [robots], URL: [FILE]})
    elsewhere = Routes(replies={URL: [FILE]})

    with pytest.raises(FetchError) as by_robots:
        _probe(routes=refused, hosts=(FILES,), obey_robots=True)
    with pytest.raises(FetchError) as by_host:
        _probe(routes=elsewhere, hosts=(MIRROR,), obey_robots=True)

    assert f"robots.txt refuses {URL}" in str(by_robots.value)
    assert [(seen.method, seen.at) for seen in refused.seen] == [("GET", ROBOTS)]
    assert "which the source does not declare" in str(by_host.value)
    assert elsewhere.seen == []


def test_a_probe_is_paced_and_asked_again_when_the_server_is_busy() -> None:
    busy = Reply(status=503, headers={"retry-after": "30"})
    routes = Routes(replies={URL: [busy, FILE]})
    sleep = sleeper()

    with _client(routes=routes, sleep=sleep) as client:
        given = source(url=f"https://{FILES}/", hosts=(FILES,), obey_robots=False)
        client.probe(url=URL, source=given)
        client.probe(url=URL, source=given)

    assert routes.places() == [URL] * 3
    # The retry waits as asked; the next probe waits out the host's interval
    assert sleep.waits == [timedelta(seconds=30), SECOND]


def test_a_probe_answered_with_an_error_is_refused() -> None:
    routes = Routes(replies={URL: [Reply(status=405)]})

    with pytest.raises(FetchError) as raised:
        _probe(routes=routes, hosts=(FILES,), obey_robots=False)

    assert f"{URL} answered 405" in str(raised.value)


def _probe_if_present(*, routes: Routes) -> Probed | None:
    with _client(routes=routes, sleep=sleeper()) as client:
        return client.probe_if_present(
            url=URL,
            source=source(url=f"https://{FILES}/", hosts=(FILES,), obey_robots=False),
        )


def test_a_file_not_there_yet_is_none_to_a_probe_that_allows_it() -> None:
    # Routes answer 404 for a place they do not hold
    routes = Routes(replies={})

    assert _probe_if_present(routes=routes) is None
    assert [(seen.method, seen.at) for seen in routes.seen] == [("HEAD", URL)]


def test_a_file_there_is_probed_as_a_probe_would() -> None:
    said = Reply(status=200, headers={"content-type": CSV, "etag": '"v3"'})

    probed = _probe_if_present(routes=Routes(replies={URL: [said]}))

    assert probed == Probed(url=URL, etag='"v3"', last_modified=None, size=None)


def test_an_error_but_not_found_is_refused_by_a_probe_that_allows_it() -> None:
    # Forbidden is not a file still to come, so it is not read as one
    routes = Routes(replies={URL: [Reply(status=403)]})

    with pytest.raises(FetchError) as raised:
        _probe_if_present(routes=routes)

    assert f"{URL} answered 403" in str(raised.value)


def test_a_fetch_reads_the_time_from_the_runs_clock() -> None:
    sleep = sleeper()
    with _client(routes=Routes(replies={}), sleep=sleep) as client:
        assert client.clock is sleep.clock

import hashlib
from datetime import timedelta
from typing import TYPE_CHECKING

import httpx
import pytest

from fryer.core.declaration import Source
from fryer.core.ids import RunId
from fryer.core.load import load_declaration
from fryer.fetch import http_file
from fryer.fetch.client import HttpClient
from fryer.fetch.errors import FetchError
from fryer.fetch.policy import POLITE
from fryer.fetch.robots import USER_AGENT
from fryer.store.fetch_record import record_fetch
from fryer.store.interface import KeyRef
from fryer.store.memory import MemoryStore
from fryer.store.raw import CHUNK
from tests.core.declarations import DATASETS
from tests.fetch.local import (
    CSV,
    DATA,
    FILE,
    ROBOTS,
    Reply,
    Routes,
    at,
    local_server,
    mock_transport,
    sleeper,
    source,
)

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.store.fetch_record import Download

HOST = "127.0.0.1"
PATH = "/pp-2024.csv"
ERROR_PAGE = b"<html><body>Something went wrong</body></html>"
LAND_REGISTRY = "publicdata.landregistry.gov.uk.s3-website-eu-west-1.amazonaws.com"


def _fetch(*, base: str, key: str, into: Path) -> Download:
    declared = source(url=f"{base}/pp-{{key}}.csv", hosts=(HOST,), obey_robots=True)
    return _fetched(declared=declared, key=key, into=into)


def _fetched(*, declared: Source, key: str, into: Path) -> Download:
    sleep = sleeper()
    with HttpClient(
        transport=httpx.HTTPTransport(),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return http_file.fetch(
            client=client,
            source=declared,
            located=at(source=declared, key=key),
            into=into,
        )


def test_a_file_from_a_local_server_is_fetched_and_stored(tmp_path: Path) -> None:
    routes = Routes(replies={PATH: [FILE]})
    store = MemoryStore()

    with local_server(routes=routes) as base:
        download = _fetch(base=base, key="2024", into=tmp_path)
    record = record_fetch(
        store=store,
        run=RunId("run-1"),
        ref=KeyRef(asset="raw.example.sales", key="2024"),
        download=download,
        code_hash="c" * 64,
    )

    assert record.url == record.final_url == f"{base}{PATH}"
    assert record.content_hash == hashlib.sha256(DATA).hexdigest()
    assert routes.places() == [ROBOTS, PATH]
    assert {seen.user_agent for seen in routes.seen} == {USER_AGENT}


@pytest.mark.parametrize(
    "reply",
    [
        Reply(status=404, headers={"content-type": "text/html"}, body=ERROR_PAGE),
        Reply(status=200, headers={"content-type": "text/html"}, body=ERROR_PAGE),
        Reply(status=500, headers={"content-type": CSV}, body=ERROR_PAGE),
    ],
    ids=["a 404", "a page with a 200", "a server error"],
)
def test_an_error_page_is_never_stored(reply: Reply, tmp_path: Path) -> None:
    routes = Routes(replies={PATH: [reply]})

    with local_server(routes=routes) as base, pytest.raises(FetchError):
        _fetch(base=base, key="2024", into=tmp_path)

    assert list(tmp_path.iterdir()) == []


def test_a_file_larger_than_a_chunk_is_streamed_whole(tmp_path: Path) -> None:
    data = DATA * (CHUNK // len(DATA) * 3)
    routes = Routes(
        replies={PATH: [Reply(status=200, headers={"content-type": CSV}, body=data)]}
    )

    with local_server(routes=routes) as base:
        download = _fetch(base=base, key="2024", into=tmp_path)

    assert download.path.read_bytes() == data


def test_a_body_that_breaks_off_is_fetched_again_from_the_start(tmp_path: Path) -> None:
    # More than a chunk, so some of it is written before the body breaks off,
    # and longer than the file, so what it left would show after the file
    part = b"x" * (CHUNK * 2)
    broken = Reply(
        status=200,
        headers={"content-type": CSV, "content-length": str(len(part) + 1)},
        body=part,
    )
    routes = Routes(replies={PATH: [broken, FILE]})
    sleep = sleeper()

    with (
        local_server(routes=routes) as base,
        HttpClient(
            transport=httpx.HTTPTransport(),
            policy=POLITE,
            clock=sleep.clock,
            sleep=sleep,
        ) as client,
    ):
        declared = source(
            url=f"{base}/pp-{{key}}.csv", hosts=(HOST,), obey_robots=False
        )
        download = http_file.fetch(
            client=client,
            source=declared,
            located=at(source=declared, key="2024"),
            into=tmp_path,
        )

    assert download.path.read_bytes() == DATA
    assert routes.places() == [PATH, PATH]
    assert sleep.waits == [timedelta(seconds=5)]


def test_a_key_cannot_reach_outside_the_path(tmp_path: Path) -> None:
    routes = Routes(replies={"/pp-..%2Fx%3Fy%3D1.csv": [FILE]})

    with local_server(routes=routes) as base:
        download = _fetch(base=base, key="../x?y=1", into=tmp_path)

    assert download.url == download.final_url == f"{base}/pp-..%2Fx%3Fy%3D1.csv"


def _bare(*, params: dict[str, str | int | float | bool], url: str | None) -> Source:
    return Source(
        fetch="http_file",
        url=url,
        hosts=(HOST,),
        terms="Synthetic test data",
        params=params,
    )


@pytest.mark.parametrize(
    ("declared", "problem"),
    [
        (_bare(params={}, url=f"http://{HOST}/a.csv"), "needs params.media_type"),
        (
            _bare(params={"media_type": 1}, url=f"http://{HOST}/a.csv"),
            "needs params.media_type",
        ),
        (
            _bare(params={"media_type": ""}, url=f"http://{HOST}/a.csv"),
            "needs params.media_type",
        ),
        (
            _bare(params={"media_type": f"{CSV};"}, url=f"http://{HOST}/a.csv"),
            (
                "needs params.media_type: params.media_type is the type the file"
                " is served as, or the types it may be served as parted by ;, and"
                " none of them empty"
            ),
        ),
    ],
    ids=[
        "no media type",
        "a media type that is not text",
        "an empty media type",
        "an empty one of its types",
    ],
)
def test_a_source_without_what_http_file_reads_is_refused(
    declared: Source, problem: str, tmp_path: Path
) -> None:
    routes = Routes(replies={})
    sleep = sleeper()

    with (
        HttpClient(
            transport=mock_transport(routes=routes),
            policy=POLITE,
            clock=sleep.clock,
            sleep=sleep,
        ) as client,
        pytest.raises(FetchError) as raised,
    ):
        http_file.fetch(
            client=client,
            source=declared,
            located=at(source=declared, key="2024"),
            into=tmp_path,
        )

    assert problem in str(raised.value)
    assert routes.seen == []


# As a source that serves some keys' files as XLSX and some as XLS
TWO_TYPES = f"{CSV}; text/plain"


@pytest.mark.parametrize("served", [CSV, "text/plain"])
def test_a_file_served_as_any_of_its_types_is_fetched(
    served: str, tmp_path: Path
) -> None:
    reply = Reply(status=200, headers={"content-type": served}, body=DATA)
    routes = Routes(replies={PATH: [reply]})

    with local_server(routes=routes) as base:
        declared = _bare(params={"media_type": TWO_TYPES}, url=f"{base}/pp-{{key}}.csv")
        download = _fetched(declared=declared, key="2024", into=tmp_path)

    assert download.path.read_bytes() == DATA


def test_a_file_served_as_none_of_its_types_is_refused(tmp_path: Path) -> None:
    reply = Reply(status=200, headers={"content-type": "text/html"}, body=ERROR_PAGE)
    routes = Routes(replies={PATH: [reply]})

    with local_server(routes=routes) as base:
        declared = _bare(params={"media_type": TWO_TYPES}, url=f"{base}/pp-{{key}}.csv")
        with pytest.raises(FetchError) as raised:
            _fetched(declared=declared, key="2024", into=tmp_path)

    assert f"served text/html, not {CSV} or text/plain" in str(raised.value)
    assert list(tmp_path.iterdir()) == []


def test_land_registry_moving_its_file_to_prod1_is_followed(tmp_path: Path) -> None:
    declared = load_declaration(path=DATASETS / "land_registry.price_paid.toml").source
    assert declared is not None
    # As the real source answered on 2026-12-21
    asked = f"http://prod.{LAND_REGISTRY}/pp-2024.csv"
    moved_to = f"http://prod1.{LAND_REGISTRY}/pp-2024.csv"
    routes = Routes(
        replies={
            asked: [Reply(status=301, headers={"location": moved_to})],
            moved_to: [FILE],
        }
    )
    sleep = sleeper()

    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        download = http_file.fetch(
            client=client,
            source=declared,
            located=at(source=declared, key="2024"),
            into=tmp_path,
        )

    assert (download.url, download.final_url) == (asked, moved_to)
    assert download.path.read_bytes() == DATA


def _probe_client(*, routes: Routes) -> HttpClient:
    sleep = sleeper()
    return HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    )


def test_a_probe_asks_after_the_key_file_quoted_as_a_fetch_is() -> None:
    asked = f"http://{HOST}/pp-..%2Fx%3Fy%3D1.csv"
    routes = Routes(replies={asked: [FILE]})

    with _probe_client(routes=routes) as client:
        declared = source(
            url=f"http://{HOST}/pp-{{key}}.csv", hosts=(HOST,), obey_robots=False
        )
        probed = http_file.probe(
            client=client, source=declared, located=at(source=declared, key="../x?y=1")
        )

    assert probed.size == len(DATA)
    assert [(seen.method, seen.at) for seen in routes.seen] == [("HEAD", asked)]

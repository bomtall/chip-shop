import json
from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import Source
from fryer.fetch import ukhsa_paged
from fryer.fetch.client import HttpClient
from fryer.fetch.errors import FetchError
from fryer.fetch.policy import POLITE
from tests.core.ukhsa_pages import (
    HOST,
    METRIC,
    NOT_A_URL,
    PER_PAGE,
    SERIES,
    link,
    links_of,
    page_of,
)
from tests.fetch.local import Reply, Routes, at, mock_transport, sleeper

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from fryer.store.fetch_record import Download

MIRROR = "mirror.example.org"
ASKED = f"{SERIES}?format=json&page_size={PER_PAGE}"
# What each page of three records says of itself
FIRST_LINKS = links_of(page=1, pages=2, count=3)
LAST_LINKS = links_of(page=2, pages=2, count=3)


@pytest.fixture(autouse=True)
def _small_pages(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ukhsa_paged, "PER_PAGE", PER_PAGE)


def _source(*, params: Mapping[str, str | int] | None = None) -> Source:
    # As every UKHSA declaration has it, its robots.txt not obeyed
    return Source(
        fetch="ukhsa_paged",
        url=f"https://{HOST}/metrics/{{key}}",
        hosts=(HOST, MIRROR),
        terms="Synthetic test data",
        obey_robots=False,
        params=dict(params or {}),
    )


def _record(*, date: str, metric: str = METRIC) -> dict[str, object]:
    return {
        "geography_code": "E99000001",
        "metric": metric,
        "age": "all",
        "date": date,
        "metric_value": 1.5,
    }


def _bytes(*, body: bytes) -> Reply:
    return Reply(status=200, headers={"content-type": "application/json"}, body=body)


def _json(*, body: object) -> Reply:
    return _bytes(body=json.dumps(body, separators=(",", ":")).encode())


def _page(*, links: dict[str, object], records: list[object]) -> Reply:
    return _json(body=page_of(links=links, records=records))


def _at(*, page: int) -> str:
    return f"{ASKED}&page={page}"


FIRST = _page(
    links=FIRST_LINKS,
    records=[_record(date="2026-11-30"), _record(date="2026-12-07")],
)
LAST = _page(links=LAST_LINKS, records=[_record(date="2026-12-14")])


def _three() -> Routes:
    return Routes(replies={_at(page=1): [FIRST], _at(page=2): [LAST]})


def _fetch(*, routes: Routes, source: Source, into: Path) -> Download:
    sleep = sleeper()
    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return ukhsa_paged.fetch(
            client=client,
            source=source,
            located=at(source=source, key=METRIC),
            into=into,
        )


def test_every_page_is_kept_as_served_one_to_a_line(tmp_path: Path) -> None:
    routes = _three()

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.path.read_bytes() == FIRST.body + b"\n" + LAST.body + b"\n"
    # Its robots.txt is not asked for, as it is not obeyed
    assert routes.places() == [_at(page=1), _at(page=2)]
    assert download.url == download.final_url == ASKED
    # The API sends nothing that tells one version from another
    assert download.etag is None
    assert download.last_modified is None
    # The pages' own files are gone once they are in the one kept
    assert list(tmp_path.iterdir()) == [download.path]


def test_a_series_of_one_page_is_asked_for_once(tmp_path: Path) -> None:
    only = _page(
        links=links_of(page=1, pages=1, count=2),
        records=[_record(date="2026-11-30"), _record(date="2026-12-07")],
    )
    routes = Routes(replies={_at(page=1): [only]})

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.path.read_bytes() == only.body + b"\n"
    assert routes.places() == [_at(page=1)]


def test_an_api_moved_elsewhere_is_recorded_where_its_pages_came_from(
    tmp_path: Path,
) -> None:
    moved = _at(page=1).replace(HOST, MIRROR)
    routes = Routes(
        replies={
            _at(page=1): [Reply(status=301, headers={"location": moved})],
            moved: [FIRST],
            _at(page=2): [LAST],
        }
    )

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.url == ASKED
    assert download.final_url == moved


def test_a_page_the_api_was_too_busy_to_send_is_asked_for_again(
    tmp_path: Path,
) -> None:
    busy = Reply(status=503, headers={"content-type": "text/html"}, body=b"busy")
    routes = Routes(replies={_at(page=1): [FIRST], _at(page=2): [busy, LAST]})

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.path.read_bytes() == FIRST.body + b"\n" + LAST.body + b"\n"
    assert routes.places() == [_at(page=1), _at(page=2), _at(page=2)]


def test_a_source_with_params_is_refused(tmp_path: Path) -> None:
    with pytest.raises(FetchError) as raised:
        _fetch(routes=_three(), source=_source(params={"page_size": 50}), into=tmp_path)

    assert "ukhsa_paged reads no params" in str(raised.value)


def test_a_source_without_a_url_is_refused(tmp_path: Path) -> None:
    source = Source(fetch="ukhsa_paged", hosts=(HOST,), terms="Synthetic test data")

    # Where its key is located, as for every pattern, before a byte is fetched
    with pytest.raises(FetchError) as raised:
        _fetch(routes=_three(), source=source, into=tmp_path)

    assert "ukhsa_paged needs the source's url" in str(raised.value)


@pytest.mark.parametrize(
    ("replies", "refusal"),
    [
        pytest.param(
            {_at(page=1): [_bytes(body=b"<html></html>")]},
            f"what {_at(page=1)} answered is not a page of the UKHSA's API",
            id="a page of html",
        ),
        pytest.param(
            {_at(page=1): [_json(body=[])]},
            f"what {_at(page=1)} answered is not a page of the UKHSA's API",
            id="an empty array",
        ),
        pytest.param(
            {_at(page=1): [_json(body=FIRST_LINKS)]},
            f"what {_at(page=1)} answered is not a page of the UKHSA's API",
            id="no records",
        ),
        pytest.param(
            {
                _at(page=1): [
                    _page(links={**FIRST_LINKS, "detail": "Invalid"}, records=[])
                ]
            },
            "answered does not say what page it is as the UKHSA's API does",
            id="a member more",
        ),
        pytest.param(
            {_at(page=1): [_page(links={**FIRST_LINKS, "count": "3"}, records=[])]},
            "answered does not say what page it is as the UKHSA's API does",
            id="a count as text",
        ),
        pytest.param(
            {
                _at(page=1): [
                    _page(links=links_of(page=1, pages=1, count=0), records=[])
                ]
            },
            f"{ASKED} holds no records",
            id="none, as for a metric it does not have",
        ),
        pytest.param(
            {
                _at(page=1): [FIRST],
                _at(page=2): [
                    _page(
                        links=links_of(page=2, pages=2, count=4),
                        records=[
                            _record(date="2026-12-14"),
                            _record(date="2026-12-21"),
                        ],
                    )
                ],
            },
            f"{ASKED} changed while it was paged",
            id="a record more part way",
        ),
        pytest.param(
            {
                _at(page=1): [
                    _page(
                        links={**FIRST_LINKS, "next": link(page=3)},
                        records=[
                            _record(date="2026-11-30"),
                            _record(date="2026-12-07"),
                        ],
                    )
                ]
            },
            "answered links to page 3 as its next page, where it is page 1 of 2",
            id="a next that does not continue",
        ),
        pytest.param(
            {
                _at(page=1): [
                    _page(
                        links={**FIRST_LINKS, "next": NOT_A_URL},
                        records=[
                            _record(date="2026-11-30"),
                            _record(date="2026-12-07"),
                        ],
                    )
                ]
            },
            # A FetchError, which fails this key alone, not the run
            f"answered links to {NOT_A_URL} as its next page, which is not a url",
            id="a next that is not a url",
        ),
        pytest.param(
            {
                _at(page=1): [FIRST],
                # The first page again, as a cache that kept no page number
                # would answer
                _at(page=2): [FIRST],
            },
            "answered links to page 2 as its next page, where it is page 2 of 2",
            id="another page",
        ),
        pytest.param(
            {
                _at(page=1): [
                    _page(links=FIRST_LINKS, records=[_record(date="2026-11-30")])
                ]
            },
            "page=1 answered with 1 records, where 2 were due",
            id="a page short",
        ),
        pytest.param(
            {
                _at(page=1): [FIRST],
                _at(page=2): [
                    _page(
                        links=LAST_LINKS,
                        records=[
                            _record(date="2026-12-14"),
                            _record(date="2026-12-21"),
                        ],
                    )
                ],
            },
            "page=2 answered with 2 records, where 1 were due",
            id="a last page too long",
        ),
        pytest.param(
            {
                _at(page=1): [
                    _page(
                        links=FIRST_LINKS,
                        records=[
                            _record(date="2026-11-30"),
                            _record(date="2026-12-07", metric="other_rateByWeek"),
                        ],
                    )
                ]
            },
            f"page=1 holds 1 records not of the metric {METRIC}",
            id="another metric",
        ),
        pytest.param(
            {
                _at(page=1): [
                    _page(links=FIRST_LINKS, records=[_record(date="2026-11-30"), 3])
                ]
            },
            f"page=1 holds 1 records not of the metric {METRIC}",
            id="a record that is not an object",
        ),
        pytest.param(
            {
                _at(page=1): [
                    _bytes(
                        body=json.dumps(
                            {
                                **FIRST_LINKS,
                                "results": [
                                    _record(date="2026-11-30"),
                                    _record(date="2026-12-07"),
                                ],
                            }
                        )
                        .encode()
                        .replace(b",", b",\n", 1)
                    )
                ]
            },
            "page=1 answered with a page over more than one line",
            id="a page over two lines",
        ),
    ],
)
def test_what_is_not_every_record_once_is_never_kept(
    tmp_path: Path, replies: Mapping[str, list[Reply]], refusal: str
) -> None:
    with pytest.raises(FetchError) as raised:
        _fetch(routes=Routes(replies=replies), source=_source(), into=tmp_path)

    assert refusal in str(raised.value)
    assert list(tmp_path.iterdir()) == []


def test_a_page_past_the_last_is_never_asked_for(tmp_path: Path) -> None:
    # The API answers 404 for one
    routes = _three()

    _fetch(routes=routes, source=_source(), into=tmp_path)

    assert _at(page=3) not in routes.places()


def test_pages_past_the_policys_largest_together_are_never_kept(
    tmp_path: Path,
) -> None:
    # Each page is within the limit, but not the file they make
    largest = len(FIRST.body) + len(LAST.body)
    sleep = sleeper()
    with (
        HttpClient(
            transport=mock_transport(routes=_three()),
            policy=POLITE.model_copy(update={"largest": largest}),
            clock=sleep.clock,
            sleep=sleep,
        ) as client,
        pytest.raises(FetchError) as raised,
    ):
        ukhsa_paged.fetch(
            client=client,
            source=_source(),
            located=at(source=_source(), key=METRIC),
            into=tmp_path,
        )

    assert f"{ASKED} sent more than {largest} bytes over its pages" in str(raised.value)
    assert list(tmp_path.iterdir()) == []


def test_a_probe_asks_nothing_and_gives_nothing_to_compare() -> None:
    routes = _three()
    sleep = sleeper()

    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        probed = ukhsa_paged.probe(
            client=client, source=_source(), located=at(source=_source(), key=METRIC)
        )

    assert routes.places() == []
    # Asked as the fetch records it, so it compares with the fetch's url
    assert probed.url == probed.final_url == ASKED
    assert probed.etag is None
    assert probed.last_modified is None
    assert probed.size is None


def test_a_probe_of_a_source_with_params_is_refused() -> None:
    source = _source(params={"page_size": 50})
    sleep = sleeper()

    with (
        HttpClient(
            transport=mock_transport(routes=_three()),
            policy=POLITE,
            clock=sleep.clock,
            sleep=sleep,
        ) as client,
        pytest.raises(FetchError) as raised,
    ):
        ukhsa_paged.probe(
            client=client, source=source, located=at(source=source, key=METRIC)
        )

    assert "ukhsa_paged reads no params" in str(raised.value)

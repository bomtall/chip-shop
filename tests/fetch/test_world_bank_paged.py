import json
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import Source
from fryer.fetch import world_bank_paged
from fryer.fetch.client import HttpClient
from fryer.fetch.errors import FetchError
from fryer.fetch.policy import POLITE
from tests.fetch.local import Reply, Routes, at, mock_transport, sleeper

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from fryer.store.fetch_record import Download

HOST = "api.example.org"
MIRROR = "mirror.example.org"
INDICATOR = "XX.SYN.TOTL"
# Small pages, so a few records make several
PER_PAGE = 2
EVERY = f"https://{HOST}/v2/country/all/indicator/{INDICATOR}?format=json"
ASKED = f"{EVERY}&per_page={PER_PAGE}"
ROBOTS = f"https://{HOST}/robots.txt"
UPDATED = "2026-12-16"
# What the API's cache says, which is not the data's version and is not kept
CACHED = "Wed, 23 Dec 2026 17:51:37 GMT"


@pytest.fixture(autouse=True)
def _small_pages(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(world_bank_paged, "PER_PAGE", PER_PAGE)


def _source(*, params: Mapping[str, str | int] | None = None) -> Source:
    return Source(
        fetch="world_bank_paged",
        url=f"https://{HOST}/v2/country/all/indicator/{{key}}",
        hosts=(HOST, MIRROR),
        terms="Synthetic test data",
        params=dict(params or {}),
    )


def _record(*, economy: str, indicator: str = INDICATOR) -> dict[str, object]:
    return {
        "indicator": {"id": indicator, "value": "Synthetic total"},
        "country": {"id": economy, "value": f"Synthetic Economy {economy}"},
        "countryiso3code": f"{economy}A",
        "date": "2025",
        "value": 1,
        "unit": "",
        "obs_status": "",
        "decimal": 0,
    }


def _metadata(
    *,
    page: int,
    pages: int = 2,
    per_page: int = PER_PAGE,
    total: int = 3,
    updated: str = UPDATED,
    **others: object,
) -> dict[str, object]:
    return {
        "page": page,
        "pages": pages,
        "per_page": per_page,
        "total": total,
        "sourceid": "2",
        "lastupdated": updated,
        **others,
    }


def _bytes(*, body: bytes) -> Reply:
    headers = {
        "content-type": "application/json;charset=utf-8",
        "last-modified": CACHED,
    }
    return Reply(status=200, headers=headers, body=body)


def _json(*, body: object) -> Reply:
    return _bytes(body=json.dumps(body, separators=(",", ":")).encode())


def _page(*, metadata: dict[str, object], records: list[object]) -> Reply:
    return _json(body=[metadata, records])


def _at(*, page: int) -> str:
    return f"{ASKED}&page={page}"


FIRST = _page(
    metadata=_metadata(page=1), records=[_record(economy="QM"), _record(economy="QN")]
)
LAST = _page(metadata=_metadata(page=2), records=[_record(economy="QP")])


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
        return world_bank_paged.fetch(
            client=client,
            source=source,
            located=at(source=source, key=INDICATOR),
            into=into,
        )


def test_every_page_is_kept_as_served_one_to_a_line(tmp_path: Path) -> None:
    routes = _three()

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.path.read_bytes() == FIRST.body + b"\n" + LAST.body + b"\n"
    assert routes.places() == [ROBOTS, _at(page=1), _at(page=2)]
    assert download.url == download.final_url == ASKED
    # The day the source was last updated, not when the API's cache was filled
    assert download.etag is None
    assert download.last_modified == datetime(2026, 12, 16, tzinfo=UTC)
    # The pages' own files are gone once they are in the one kept
    assert list(tmp_path.iterdir()) == [download.path]


def test_an_indicator_of_one_page_is_asked_for_once(tmp_path: Path) -> None:
    only = _page(
        metadata=_metadata(page=1, pages=1, total=2),
        records=[_record(economy="QM"), _record(economy="QN")],
    )
    routes = Routes(replies={_at(page=1): [only]})

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.path.read_bytes() == only.body + b"\n"
    assert routes.places() == [ROBOTS, _at(page=1)]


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
    sleep = sleeper()

    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        download = world_bank_paged.fetch(
            client=client,
            source=_source(),
            located=at(source=_source(), key=INDICATOR),
            into=tmp_path,
        )

    assert download.path.read_bytes() == FIRST.body + b"\n" + LAST.body + b"\n"
    assert routes.places() == [ROBOTS, _at(page=1), _at(page=2), _at(page=2)]
    assert POLITE.first_wait in sleep.waits


def test_a_source_with_params_is_refused(tmp_path: Path) -> None:
    with pytest.raises(FetchError) as raised:
        _fetch(routes=_three(), source=_source(params={"per_page": 50}), into=tmp_path)

    assert "world_bank_paged reads no params" in str(raised.value)


def test_a_source_without_a_url_is_refused(tmp_path: Path) -> None:
    source = Source(
        fetch="world_bank_paged", hosts=(HOST,), terms="Synthetic test data"
    )

    # Where its key is located, as for every pattern, before a byte is fetched
    with pytest.raises(FetchError) as raised:
        _fetch(routes=_three(), source=source, into=tmp_path)

    assert "world_bank_paged needs the source's url" in str(raised.value)


ERROR = [
    {
        "message": [
            {
                "id": "120",
                "key": "Invalid value",
                "value": "The provided parameter value is not valid",
            }
        ]
    }
]


@pytest.mark.parametrize(
    ("replies", "refusal"),
    [
        pytest.param(
            {_at(page=1): [_json(body=ERROR)]},
            "page=1 answered with an error: [{'id': '120', 'key': 'Invalid value'",
            id="an error",
        ),
        pytest.param(
            {_at(page=1): [_bytes(body=b"<html></html>")]},
            "answered with what is not a page of the World Bank's",
            id="a page of html",
        ),
        pytest.param(
            {_at(page=1): [_json(body=_metadata(page=1))]},
            "answered with what is not a page of the World Bank's",
            id="what the page is, alone",
        ),
        pytest.param(
            {_at(page=1): [_json(body=[_metadata(page=1), None])]},
            "answered with what is not a page of the World Bank's",
            id="no list of records",
        ),
        pytest.param(
            {
                _at(page=1): [
                    _page(metadata={**_metadata(page=1), "pages": "2"}, records=[])
                ]
            },
            "does not say what page it is as the World Bank does",
            id="a number as text",
        ),
        pytest.param(
            {_at(page=1): [_page(metadata=_metadata(page=1, footnote=""), records=[])]},
            "does not say what page it is as the World Bank does",
            id="a member more",
        ),
        pytest.param(
            {
                _at(page=1): [
                    _page(metadata=_metadata(page=1, updated="16/12/2026"), records=[])
                ]
            },
            "'16/12/2026' is not a day written as YYYY-MM-DD",
            id="a day written another way",
        ),
        pytest.param(
            {
                _at(page=1): [
                    _page(metadata=_metadata(page=1, updated="20261216"), records=[])
                ]
            },
            "'20261216' is not a day written as YYYY-MM-DD",
            id="a day without its dashes",
        ),
        pytest.param(
            {_at(page=1): [_page(metadata=_metadata(page=2), records=[])]},
            "answered with page 2 of 2 records, where page 1 of 2 was asked for",
            id="another page",
        ),
        pytest.param(
            {_at(page=1): [_page(metadata=_metadata(page=1, per_page=50), records=[])]},
            "answered with page 1 of 50 records, where page 1 of 2 was asked for",
            id="pages of another size",
        ),
        pytest.param(
            {
                _at(page=1): [
                    _page(metadata=_metadata(page=1, pages=0, total=0), records=[])
                ]
            },
            f"{ASKED} holds no records",
            id="none",
        ),
        pytest.param(
            {_at(page=1): [_page(metadata=_metadata(page=1, pages=3), records=[])]},
            f"{ASKED} says its 3 records are in 3 pages, where 2 were due",
            id="pages that cannot hold them",
        ),
        pytest.param(
            {
                _at(page=1): [FIRST],
                _at(page=2): [
                    _page(
                        metadata=_metadata(page=2, updated="2026-12-17"),
                        records=[_record(economy="QP")],
                    )
                ],
            },
            f"{ASKED} changed while it was paged",
            id="a new version part way",
        ),
        pytest.param(
            {
                _at(page=1): [FIRST],
                _at(page=2): [
                    _page(
                        metadata=_metadata(page=2, total=4),
                        records=[_record(economy="QP"), _record(economy="QR")],
                    )
                ],
            },
            f"{ASKED} changed while it was paged",
            id="a record more part way",
        ),
        pytest.param(
            {
                _at(page=1): [
                    _page(metadata=_metadata(page=1), records=[_record(economy="QM")])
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
                        metadata=_metadata(page=2),
                        records=[_record(economy="QP"), _record(economy="QR")],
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
                        metadata=_metadata(page=1),
                        records=[
                            _record(economy="QM"),
                            _record(economy="QN", indicator="XX.SYN.ZS"),
                        ],
                    )
                ]
            },
            f"page=1 holds 1 records not of the indicator {INDICATOR}",
            id="another indicator",
        ),
        pytest.param(
            {
                _at(page=1): [
                    _page(
                        metadata=_metadata(page=1), records=[_record(economy="QM"), 3]
                    )
                ]
            },
            f"page=1 holds 1 records not of the indicator {INDICATOR}",
            id="a record that is not an object",
        ),
        pytest.param(
            {
                _at(page=1): [
                    _bytes(
                        body=json.dumps(
                            [
                                _metadata(page=1),
                                [_record(economy="QM"), _record(economy="QN")],
                            ]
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
        world_bank_paged.fetch(
            client=client,
            source=_source(),
            located=at(source=_source(), key=INDICATOR),
            into=tmp_path,
        )

    assert f"{ASKED} sent more than {largest} bytes over its pages" in str(raised.value)
    assert list(tmp_path.iterdir()) == []


def test_a_probe_asks_for_one_record_and_gives_the_day_the_source_was_updated() -> None:
    one = f"{EVERY}&per_page={world_bank_paged.PROBED}"
    first = _page(
        metadata=_metadata(page=1, pages=3, per_page=world_bank_paged.PROBED),
        records=[_record(economy="QM")],
    )
    routes = Routes(replies={f"{one}&page=1": [first]})
    sleep = sleeper()

    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        probed = world_bank_paged.probe(
            client=client, source=_source(), located=at(source=_source(), key=INDICATOR)
        )

    assert routes.places() == [ROBOTS, f"{one}&page=1"]
    # Asked as the fetch records it, so a probe compares with the fetch's url
    assert probed.url == ASKED
    assert probed.final_url == f"{one}&page=1"
    assert probed.etag is None
    assert probed.last_modified == datetime(2026, 12, 16, tzinfo=UTC)
    # The page's size is not the pages', so there is none to compare
    assert probed.size is None


def test_a_probe_of_a_source_with_params_is_refused() -> None:
    source = _source(params={"per_page": 50})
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
        world_bank_paged.probe(
            client=client, source=source, located=at(source=source, key=INDICATOR)
        )

    assert "world_bank_paged reads no params" in str(raised.value)

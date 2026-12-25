import json
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import httpx
import pytest

from fryer.core.declaration import Source
from fryer.core.load import load_declaration
from fryer.fetch import arcgis_paged
from fryer.fetch.client import HttpClient
from fryer.fetch.errors import FetchError
from fryer.fetch.policy import POLITE
from tests.core.declarations import DATASETS
from tests.fetch.local import Reply, Routes, at, mock_transport, sleeper

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from fryer.store.fetch_record import Download

HOST = "services.example.org"
MIRROR = "mirror.example.org"
LAYER = "/arcgis/rest/services/Areas_{key}/FeatureServer/0/query"
# As the pattern asks: every feature, every field, longitude and latitude, in
# object id order, as GeoJSON
QUERY = "where=1%3D1&outFields=%2A&outSR=4326&orderByFields=FID&f=geojson"
ASKED = f"https://{HOST}{LAYER.replace('{key}', 'BUC')}?{QUERY}"
COUNT = f"{ASKED}&returnCountOnly=true"
ROBOTS = f"https://{HOST}/robots.txt"
VERSION = "sd1_42"
CHANGED = "Tue, 27 Feb 2024 18:18:23 GMT"
LATER = "Wed, 28 Feb 2024 09:00:00 GMT"
PARAMS = {"page_size": 2, "order_by": "FID"}
ENGLISH_REGIONS = 9


def _source(*, params: Mapping[str, str | int] = PARAMS) -> Source:
    return Source(
        fetch="arcgis_paged",
        url=f"https://{HOST}{LAYER}",
        hosts=(HOST, MIRROR),
        terms="Synthetic test data",
        params=dict(params),
    )


def _json(
    *, body: object, version: str | None = VERSION, changed: str | None = CHANGED
) -> Reply:
    return _bytes(
        body=json.dumps(body, separators=(",", ":")).encode(),
        version=version,
        changed=changed,
    )


def _bytes(
    *, body: bytes, version: str | None = VERSION, changed: str | None = CHANGED
) -> Reply:
    headers = {"content-type": "application/json; charset=utf-8"}
    if version is not None:
        headers["etag"] = version
    if changed is not None:
        headers["last-modified"] = changed
    return Reply(status=200, headers=headers, body=body)


def _counted(
    *, count: object, version: str | None = VERSION, changed: str | None = CHANGED
) -> Reply:
    return _json(
        body={
            "type": "FeatureCollection",
            "properties": {"count": count},
            "features": [],
        },
        version=version,
        changed=changed,
    )


def _feature(*, fid: int) -> dict[str, object]:
    return {
        "type": "Feature",
        "id": fid,
        "geometry": {"type": "Point", "coordinates": [-1.5, 52.25]},
        "properties": {"FID": fid},
    }


def _page(*, fids: range, more: bool) -> dict[str, object]:
    page: dict[str, object] = {"type": "FeatureCollection"}
    if more:
        page["properties"] = {"exceededTransferLimit": True}
    page["features"] = [_feature(fid=fid) for fid in fids]
    return page


def _paged(*, offset: int) -> str:
    return f"{ASKED}&resultOffset={offset}&resultRecordCount=2"


FIRST = _json(body=_page(fids=range(1, 3), more=True))
LAST = _json(body=_page(fids=range(3, 4), more=False))


def _fetch(*, routes: Routes, source: Source, into: Path, key: str = "BUC") -> Download:
    sleep = sleeper()
    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return arcgis_paged.fetch(
            client=client, source=source, located=at(source=source, key=key), into=into
        )


def _three() -> Routes:
    return Routes(
        replies={
            COUNT: [_counted(count=3)],
            _paged(offset=0): [FIRST],
            _paged(offset=2): [LAST],
        }
    )


def test_every_page_is_kept_as_served_one_to_a_line(tmp_path: Path) -> None:
    routes = _three()

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.path.read_bytes() == FIRST.body + b"\n" + LAST.body + b"\n"
    assert routes.places() == [ROBOTS, COUNT, _paged(offset=0), _paged(offset=2)]
    assert download.url == download.final_url == ASKED
    assert download.etag == VERSION
    assert download.last_modified == datetime(2024, 2, 27, 18, 18, 23, tzinfo=UTC)
    # The pages' own files are gone once they are in the one kept
    assert list(tmp_path.iterdir()) == [download.path]


def test_a_layer_without_an_etag_is_versioned_by_its_last_modified(
    tmp_path: Path,
) -> None:
    first = _json(body=_page(fids=range(1, 3), more=True), version=None)
    routes = Routes(
        replies={
            COUNT: [_counted(count=3, version=None)],
            _paged(offset=0): [first],
            _paged(offset=2): [
                _json(body=_page(fids=range(3, 4), more=False), version=None)
            ],
        }
    )

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.etag is None
    assert download.last_modified == datetime(2024, 2, 27, 18, 18, 23, tzinfo=UTC)
    assert download.path.read_bytes() == first.body + b"\n" + LAST.body + b"\n"


def test_a_layer_moved_elsewhere_is_recorded_where_its_pages_came_from(
    tmp_path: Path,
) -> None:
    moved = _paged(offset=0).replace(HOST, MIRROR)
    routes = Routes(
        replies={
            COUNT: [_counted(count=3)],
            _paged(offset=0): [Reply(status=301, headers={"location": moved})],
            moved: [FIRST],
            _paged(offset=2): [LAST],
        }
    )

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.url == ASKED
    assert download.final_url == moved


def test_a_key_cannot_reach_outside_the_path(tmp_path: Path) -> None:
    asked = ASKED.replace("Areas_BUC", "Areas_..%2Fx%3Fy%3D1")
    routes = Routes(
        replies={
            f"{asked}&returnCountOnly=true": [_counted(count=1)],
            f"{asked}&resultOffset=0&resultRecordCount=2": [LAST],
        }
    )

    download = _fetch(routes=routes, source=_source(), into=tmp_path, key="../x?y=1")

    assert download.url == asked


@pytest.mark.parametrize(
    "params",
    [
        pytest.param({}, id="none"),
        pytest.param({"page_size": 0, "order_by": "FID"}, id="pages of nothing"),
        pytest.param({"page_size": "2", "order_by": "FID"}, id="a size as text"),
        pytest.param({"page_size": 2, "order_by": ""}, id="no order"),
        pytest.param({**PARAMS, "media_type": "text/csv"}, id="one more"),
    ],
)
def test_a_source_without_what_arcgis_paged_reads_is_refused(
    tmp_path: Path, params: Mapping[str, str | int]
) -> None:
    with pytest.raises(FetchError) as raised:
        _fetch(routes=_three(), source=_source(params=params), into=tmp_path)

    assert "arcgis_paged needs params page_size and order_by, and no others" in str(
        raised.value
    )


ERROR = {"error": {"code": 400, "message": "", "details": ["bad outFields"]}}


@pytest.mark.parametrize(
    ("replies", "refusal"),
    [
        pytest.param(
            {COUNT: [_json(body=ERROR)]},
            "returnCountOnly=true answered with an error: {'code': 400",
            id="an error for a count",
        ),
        pytest.param(
            {COUNT: [_bytes(body=b"<html></html>")]},
            "answered with what is not a JSON object",
            id="a page of html",
        ),
        pytest.param(
            {COUNT: [_json(body=[3])]},
            "answered with what is not a JSON object",
            id="a list",
        ),
        pytest.param(
            {COUNT: [_json(body={"count": 3})]},
            "answered with what is not a GeoJSON FeatureCollection",
            id="a count as JSON, not GeoJSON",
        ),
        pytest.param(
            {COUNT: [_json(body={"type": "FeatureCollection", "features": []})]},
            "did not count its features",
            id="no count",
        ),
        pytest.param(
            {COUNT: [_counted(count=True)]},
            "did not count its features",
            id="a count that is a flag",
        ),
        pytest.param(
            {COUNT: [_counted(count=-1)]},
            "did not count its features",
            id="fewer than none",
        ),
        pytest.param(
            {COUNT: [_counted(count=0)]},
            f"{ASKED} counts no features",
            id="none",
        ),
        pytest.param(
            {
                COUNT: [_counted(count=3)],
                _paged(offset=0): [FIRST],
                _paged(offset=2): [
                    _json(body=_page(fids=range(3, 4), more=False), version="sd1_43")
                ],
            },
            f"{ASKED} changed while it was paged",
            id="a new version part way",
        ),
        pytest.param(
            {
                COUNT: [_counted(count=3, version=None)],
                _paged(offset=0): [
                    _json(body=_page(fids=range(1, 3), more=True), version=None)
                ],
                _paged(offset=2): [
                    _json(
                        body=_page(fids=range(1, 2), more=False),
                        version=None,
                        changed=LATER,
                    )
                ],
            },
            f"{ASKED} changed while it was paged",
            id="a new version part way, by its last-modified alone",
        ),
        pytest.param(
            {COUNT: [_counted(count=3, version=None, changed=None)]},
            f"{ASKED} has no ETag or Last-Modified, so a change while it was paged",
            id="a layer with no version",
        ),
        pytest.param(
            {
                COUNT: [_counted(count=3)],
                _paged(offset=0): [_json(body=_page(fids=range(1, 1), more=True))],
            },
            "answered with 0 features, where 1 to 2 were due",
            id="a page of nothing",
        ),
        pytest.param(
            {
                COUNT: [_counted(count=3)],
                _paged(offset=0): [_json(body=_page(fids=range(1, 4), more=False))],
            },
            "answered with 3 features, where 1 to 2 were due",
            id="a page too long",
        ),
        pytest.param(
            {
                COUNT: [_counted(count=3)],
                _paged(offset=0): [FIRST],
                _paged(offset=2): [_json(body=_page(fids=range(3, 4), more=True))],
            },
            "says there are more features than the 3 counted",
            id="more than counted",
        ),
        pytest.param(
            {
                COUNT: [_counted(count=3)],
                _paged(offset=0): [
                    _bytes(
                        body=json.dumps(_page(fids=range(1, 3), more=True))
                        .encode()
                        .replace(b",", b",\n", 1)
                    )
                ],
            },
            "answered with a page over more than one line",
            id="a page over two lines",
        ),
        pytest.param(
            {
                COUNT: [_counted(count=3)],
                _paged(offset=0): [_json(body={"type": "FeatureCollection"})],
            },
            "answered with no list of features",
            id="no features",
        ),
    ],
)
def test_what_is_not_every_feature_once_is_never_kept(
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
        arcgis_paged.fetch(
            client=client,
            source=_source(),
            located=at(source=_source(), key="BUC"),
            into=tmp_path,
        )

    assert f"{ASKED} sent more than {largest} bytes over its pages" in str(raised.value)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.integration
def test_the_ons_regions_are_paged_whole(tmp_path: Path) -> None:
    # The smallest key of the boundary set, about 100 kB, from the ONS's server
    declaration = load_declaration(path=DATASETS / "ons.regions_december_2023.toml")
    assert declaration.source is not None
    sleep = sleeper()

    with HttpClient(
        transport=httpx.HTTPTransport(),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        download = arcgis_paged.fetch(
            client=client,
            source=declaration.source,
            located=at(source=declaration.source, key="BUC"),
            into=tmp_path,
        )

    pages = download.path.read_bytes().splitlines()
    features = [json.loads(page)["features"] for page in pages]
    assert all(len(each) == 1 for each in features)
    assert len(pages) == ENGLISH_REGIONS


def test_a_probe_asks_for_the_count_alone_and_gives_the_layers_version() -> None:
    routes = Routes(replies={COUNT: [_counted(count=3)]})
    sleep = sleeper()

    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        probed = arcgis_paged.probe(
            client=client, source=_source(), located=at(source=_source(), key="BUC")
        )

    assert routes.places() == [ROBOTS, COUNT]
    # Asked as the fetch records it, so a probe compares with the fetch's url
    assert probed.url == ASKED
    assert probed.final_url == COUNT
    assert probed.etag == VERSION
    assert probed.last_modified == datetime(2024, 2, 27, 18, 18, 23, tzinfo=UTC)
    # The count's size is not the pages', so there is none to compare
    assert probed.size is None

from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import Source
from fryer.fetch import govuk_spreadsheet
from fryer.fetch.client import HttpClient
from fryer.fetch.errors import FetchError
from fryer.fetch.policy import POLITE
from tests.clean.visits import MEDIA_TYPES
from tests.fetch.govuk_pages import attachment, content_item, workbook
from tests.fetch.local import CSV, Reply, Routes, at, mock_transport, sleeper

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from fryer.fetch.probed import Probed
    from fryer.store.fetch_record import Download

SITE = "www.example.org"
ASSETS = "assets.example.org"
PAGE = f"https://{SITE}/api/content/government/statistical-data-sets/synthetic-prices"
XLSX = MEDIA_TYPES["xlsx"]
PREFIX, SUFFIX = "table_999", ".xlsx"
PARAMS = {
    "media_type": XLSX,
    "filename_prefix": PREFIX,
    "filename_suffix": SUFFIX,
    "sheet": "9.9.9",
    "header": "A5",
}
# Each upload at a folder of its own id, under the same name each time
FILE = f"https://{ASSETS}/media/0a1b2c3d4e5f60718293a4b5/{PREFIX}{SUFFIX}"
# Bytes the fetch keeps as served; the build, not the fetch, reads them
DATA = b"PK\x03\x04synthetic workbook"
ROBOTS = [f"https://{host}/robots.txt" for host in (SITE, ASSETS)]
UPDATED = "2026-12-17T09:30:17+00:00"


CURRENT = workbook(filename=f"{PREFIX}{SUFFIX}", url=FILE, size=len(DATA))
# The page's other workbook, and the same table as CSV, neither of them read
OTHERS = [
    workbook(
        filename="table_9910.xlsx",
        url=f"https://{ASSETS}/media/0b/9910.xlsx",
        size=len(DATA),
    ),
    attachment(
        filename=f"{PREFIX}.csv",
        url=f"https://{ASSETS}/media/0c/{PREFIX}.csv",
        size=len(DATA),
    ),
]


def _source(*, params: Mapping[str, str | int | bool] = PARAMS) -> Source:
    return Source(
        fetch="govuk_spreadsheet",
        url=PAGE,
        hosts=(SITE, ASSETS),
        terms="Synthetic test data",
        params=dict(params),
    )


def _routes(*, served: str = XLSX) -> Routes:
    page = content_item(attachments=[*OTHERS, CURRENT], updated=UPDATED)
    workbook = Reply(status=200, headers={"content-type": served}, body=DATA)
    return Routes(replies={PAGE: [page], FILE: [workbook]})


def _client(*, routes: Routes) -> HttpClient:
    sleep = sleeper()
    return HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    )


def _fetch(*, routes: Routes, source: Source, into: Path) -> Download:
    with _client(routes=routes) as client:
        return govuk_spreadsheet.fetch(
            client=client,
            source=source,
            located=at(source=source, key="all"),
            into=into,
        )


def _probe(*, routes: Routes, source: Source) -> Probed:
    with _client(routes=routes) as client:
        return govuk_spreadsheet.probe(
            client=client, source=source, located=at(source=source, key="all")
        )


def test_the_workbook_the_page_attaches_is_found_and_kept_as_served(
    tmp_path: Path,
) -> None:
    routes = _routes()

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.path.read_bytes() == DATA
    assert routes.places() == [ROBOTS[0], PAGE, ROBOTS[1], FILE]
    assert download.url == download.final_url == FILE
    # The page is not kept, only the workbook
    assert list(tmp_path.iterdir()) == [download.path]


def test_a_probe_asks_the_page_alone_for_the_workbook_and_its_size() -> None:
    routes = _routes()

    probed = _probe(routes=routes, source=_source())

    assert routes.downloads() == [PAGE]
    assert probed.url == FILE
    assert probed.size == len(DATA)
    assert probed.etag is None
    assert probed.last_modified is None


def test_a_table_of_period_columns_is_found_and_asked_after_as_any_other(
    tmp_path: Path,
) -> None:
    # The build reads it long; the fetch and the probe pass the flag over
    source = _source(params={**PARAMS, "period_columns": True})
    routes = _routes()

    download = _fetch(routes=routes, source=source, into=tmp_path)
    probed = _probe(routes=routes, source=source)

    assert download.path.read_bytes() == DATA
    assert routes.downloads() == [PAGE, FILE, PAGE]
    assert download.url == probed.url == FILE


# A workbook each of whose editions the page attaches beside those before it,
# each named by the day it was published, as Defra's family food datasets are
EDITION = "synthetic_hh_"
EDITIONS = {
    day: workbook(
        filename=f"{EDITION}{day}{SUFFIX}",
        url=f"https://{ASSETS}/media/0d{day}/{EDITION}{day}{SUFFIX}",
        size=len(DATA),
    )
    for day in ("6Nov25", "17Sep26", "17Mar26")
}
NEWEST = str(EDITIONS["17Sep26"]["url"])


def test_the_newest_edition_by_the_day_in_its_name_is_found_and_asked_after(
    tmp_path: Path,
) -> None:
    source = _source(
        params={
            **PARAMS,
            "filename_prefix": EDITION,
            "filename_date": "%d%b%y",
            "months_back": 15,
        }
    )
    page = content_item(attachments=[*OTHERS, *EDITIONS.values()], updated=UPDATED)
    served = Reply(status=200, headers={"content-type": XLSX}, body=DATA)
    routes = Routes(replies={PAGE: [page, page], NEWEST: [served]})

    download = _fetch(routes=routes, source=source, into=tmp_path)
    probed = _probe(routes=routes, source=source)

    assert routes.downloads() == [PAGE, NEWEST, PAGE]
    assert download.url == probed.url == NEWEST


def test_a_workbook_served_as_another_type_is_never_kept(tmp_path: Path) -> None:
    routes = _routes(served=CSV)

    with pytest.raises(FetchError) as raised:
        _fetch(routes=routes, source=_source(), into=tmp_path)

    assert f"{FILE} served {CSV}, not {XLSX}" in str(raised.value)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    "params",
    [
        *(
            pytest.param(
                {name: value for name, value in PARAMS.items() if name != left},
                id=f"no {left}",
            )
            for left in PARAMS
        ),
        pytest.param({**PARAMS, "sheet": ""}, id="an empty sheet"),
        pytest.param({**PARAMS, "header": 5}, id="a header that is no text"),
        pytest.param({**PARAMS, "period_columns": "true"}, id="no flag of periods"),
        # One more, as an encoding would be, which is not read, so a source is
        # never taken as read in it
        pytest.param({**PARAMS, "encoding": "windows-1252"}, id="another param"),
    ],
)
def test_a_source_without_what_govuk_spreadsheet_reads_alone_asks_nothing(
    tmp_path: Path, params: Mapping[str, str | int | bool]
) -> None:
    routes = _routes()
    source = _source(params=params)

    with pytest.raises(FetchError) as fetched:
        _fetch(routes=routes, source=source, into=tmp_path)
    with pytest.raises(FetchError) as probed:
        _probe(routes=routes, source=source)

    expected = (
        "govuk_spreadsheet needs params.media_type, params.filename_prefix,"
        " params.filename_suffix, params.sheet and params.header, each text, and"
        " no others"
    )
    assert expected in str(fetched.value)
    assert expected in str(probed.value)
    assert routes.seen == []

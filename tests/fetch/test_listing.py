import json
from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import (
    DiscoveredKeys,
    ItemListing,
    LinkListing,
    ListedKeys,
    NewestKeys,
    NewestListing,
    PageListing,
    Source,
)
from fryer.core.period import Step
from fryer.fetch.client import HttpClient
from fryer.fetch.errors import FetchError
from fryer.fetch.listing import discover, keys_linked
from fryer.fetch.policy import POLITE
from fryer.fetch.wordpress_pages import MOST_PAGES
from tests.fetch.local import NOT_FOUND, Reply, Routes, mock_transport, sleeper

if TYPE_CHECKING:
    from pathlib import Path

URL = "https://data.example.org/files/sales-{key}.csv"
PAGE = "https://www.example.org/releases"
HTML = "text/html"
JSON = "application/json"
# The pattern of one file a key, and of one publication of a period a key
FILE = "http_file"
PUBLICATIONS = "http_publications"
LISTED = b"""<ul>
<li><a href="https://data.example.org/files/sales-2025.csv">2025</a></li>
<li><a href="https://data.example.org/files/sales-provisional-2026.csv">so far</a></li>
<li><a href="https://data.example.org/files/sales-2024.csv">2024</a></li>
<li><a href="https://data.example.org/files/sales-last-5-years.csv">recent</a></li>
<li><a href="https://data.example.org/files/costs-2023.csv">costs</a></li>
</ul>
"""
KEYS = DiscoveredKeys(
    kind="discovered",
    step=Step.YEAR,
    listing=LinkListing(kind="links", url=PAGE, media_type=HTML),
)


def _source(*, url: str | None, fetch: str) -> Source:
    return Source(
        fetch=fetch,
        url=url,
        hosts=("www.example.org", "data.example.org"),
        terms="Synthetic test data",
        params={"media_type": "text/csv"},
    )


def _discover(*, replies: list[Reply], url: str | None, into: Path) -> dict[str, str]:
    routes = Routes(replies={PAGE: replies})
    sleep = sleeper()
    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return discover(
            client=client, source=_source(url=url, fetch=FILE), keys=KEYS, into=into
        )


def _page(*, body: bytes, media_type: str) -> Reply:
    return Reply(status=200, headers={"content-type": media_type}, body=body)


def test_the_keys_linked_are_the_years_at_the_source_url() -> None:
    found = keys_linked(text=LISTED.decode(), url=URL, step=Step.YEAR)

    assert found == {"2024", "2025"}


def test_a_link_given_twice_is_one_key() -> None:
    text = LISTED.decode() * 2

    assert keys_linked(text=text, url=URL, step=Step.YEAR) == {"2024", "2025"}


def test_keys_are_read_in_the_format_of_their_step() -> None:
    text = "sales-2025-05.csv sales-2025-5.csv sales-2025.csv sales-2024-11.csv"

    found = keys_linked(text=text, url="sales-{key}.csv", step=Step.MONTH)

    assert found == {"2025-05", "2024-11"}


def test_a_start_of_a_link_cut_off_before_its_end_finds_nothing() -> None:
    text = "https://data.example.org/files/sales-2025"

    assert keys_linked(text=text, url=URL, step=Step.YEAR) == frozenset()


def test_a_page_listing_a_new_year_offers_it(tmp_path: Path) -> None:
    later = LISTED.replace(
        b"<ul>\n",
        b'<ul>\n<li><a href="https://data.example.org/files/sales-2026.csv">x</a>\n',
    )

    found = _discover(
        replies=[_page(body=later, media_type=HTML)], url=URL, into=tmp_path
    )

    assert found == {
        key: f"https://data.example.org/files/sales-{key}.csv"
        for key in ("2024", "2025", "2026")
    }
    # The page is read and let go, never kept
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    ("reply", "problem"),
    [
        (NOT_FOUND, "answered 404"),
        (_page(body=LISTED, media_type="text/csv"), "served text/csv, not text/html"),
        (
            _page(body="<p>caf\u00e9</p>".encode("latin-1"), media_type=HTML),
            "is not text in UTF-8",
        ),
        (
            _page(body=b"<p>Nothing published yet</p>", media_type=HTML),
            "links to no year key at https://data.example.org/files/sales-{key}.csv",
        ),
    ],
    ids=["a missing page", "a page of another type", "not UTF-8", "no key linked"],
)
def test_a_listing_that_cannot_be_read_fails_the_listing(
    tmp_path: Path, reply: Reply, problem: str
) -> None:
    with pytest.raises(FetchError) as raised:
        _discover(replies=[reply], url=URL, into=tmp_path)

    assert problem in str(raised.value)
    assert list(tmp_path.iterdir()) == []


def test_a_source_without_a_url_has_nothing_to_find(tmp_path: Path) -> None:
    with pytest.raises(FetchError) as raised:
        _discover(
            replies=[_page(body=LISTED, media_type=HTML)], url=None, into=tmp_path
        )

    assert "finds each key in the source's url, which is missing" in str(raised.value)


SEARCH = "https://www.example.org/sharing/rest/search?q=sales&f=json"
ITEMS = DiscoveredKeys(
    kind="discovered",
    step=Step.MONTH,
    listing=ItemListing(
        kind="arcgis_items",
        url=SEARCH,
        media_type=JSON,
        names=("SALES_%b_%Y.zip",),
        file_url="https://www.example.org/items/{item}/data",
        start="2025-01",
    ),
)


def _discover_items(*, body: bytes, into: Path) -> dict[str, str]:
    routes = Routes(replies={SEARCH: [_page(body=body, media_type=JSON)]})
    sleep = sleeper()
    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return discover(
            client=client, source=_source(url=None, fetch=FILE), keys=ITEMS, into=into
        )


def test_a_search_offers_each_release_at_its_items_file(tmp_path: Path) -> None:
    body = b'{"results": [{"id": "a1", "name": "SALES_NOV_2025.zip"}]}'

    found = _discover_items(body=body, into=tmp_path)

    assert found == {"2025-11": "https://www.example.org/items/a1/data"}
    assert list(tmp_path.iterdir()) == []


def test_a_search_that_lists_no_release_fails_the_listing(tmp_path: Path) -> None:
    body = b'{"results": [{"id": "a1", "name": "SALES_User_Guide.zip"}]}'

    with pytest.raises(FetchError) as raised:
        _discover_items(body=body, into=tmp_path)

    assert f"{SEARCH} lists no item named as a month release" in str(raised.value)


PAGES = "https://www.example.org/wp-json/wp/v2/pages?parent=7"
# As many pages as WordPress gives at once, which the declared url leaves out
PAGES_ASKED = f"{PAGES}&per_page=100"
LISTED_PAGES = DiscoveredKeys(
    kind="discovered",
    step=Step.MONTH,
    listing=PageListing(
        kind="wordpress_pages",
        url=PAGES,
        media_type=JSON,
        names=("Monthly sales %B %Y",),
        suffix=".csv",
        start="2025-11",
    ),
)


NEWEST = NewestKeys(
    kind="newest",
    listing=NewestListing(
        kind="wordpress_newest",
        url=PAGES,
        media_type=JSON,
        names=("Sales to %B %Y",),
        suffix=".csv",
    ),
)


def _discover_pages(*, html: str, into: Path, keys: ListedKeys) -> dict[str, str]:
    body = json.dumps(
        [{"link": "https://www.example.org/sales/", "content": {"rendered": html}}]
    )
    routes = Routes(replies={PAGES_ASKED: [_page(body=body.encode(), media_type=JSON)]})
    sleep = sleeper()
    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return discover(
            client=client, source=_source(url=None, fetch=FILE), keys=keys, into=into
        )


def test_pages_offer_each_month_at_the_file_its_link_gives(tmp_path: Path) -> None:
    html = '<a href="/files/n-x1.csv">Monthly sales November 2025 (CSV, 28KB)</a>'

    found = _discover_pages(html=html, into=tmp_path, keys=LISTED_PAGES)

    assert found == {"2025-11": "https://www.example.org/files/n-x1.csv"}
    assert list(tmp_path.iterdir()) == []


def test_pages_that_link_to_no_month_fail_the_listing(tmp_path: Path) -> None:
    html = '<a href="/files/n-x1.xls">Monthly sales November 2025 (XLS)</a>'

    with pytest.raises(FetchError) as raised:
        _discover_pages(html=html, into=tmp_path, keys=LISTED_PAGES)

    assert f"{PAGES} links to no file named as a month key" in str(raised.value)


def test_pages_offer_the_one_key_of_a_series_at_its_newest_file(
    tmp_path: Path,
) -> None:
    # Asked for every page at once, as a listing of pages is
    html = (
        '<a href="/files/s-y2.csv">Sales to December 2025 (CSV)</a>'
        '<a href="/files/s-x1.csv">Sales to November 2025 (CSV)</a>'
    )

    found = _discover_pages(html=html, into=tmp_path, keys=NEWEST)

    assert found == {"all": "https://www.example.org/files/s-y2.csv"}
    assert list(tmp_path.iterdir()) == []


def test_pages_that_link_to_no_file_of_the_series_fail_the_listing(
    tmp_path: Path,
) -> None:
    html = '<a href="/files/s-x1.xlsx">Sales to November 2025 (XLSX)</a>'

    with pytest.raises(FetchError) as raised:
        _discover_pages(html=html, into=tmp_path, keys=NEWEST)

    assert f"{PAGES} links to no .csv file named as Sales to %B %Y" in str(raised.value)


QUARTERS = DiscoveredKeys(
    kind="discovered",
    step=Step.QUARTER,
    listing=PageListing(
        kind="wordpress_pages",
        url=f"{PAGES}&_fields=id",
        media_type=JSON,
        names=("Assessments {financial_year}: Quarter {financial_quarter}",),
        suffix=".csv",
        start="2026-Q2",
    ),
)
# The year pages under the work area, asked for their ids alone, then the
# quarters' pages under all of them, each in one request
YEARS_ASKED = f"{PAGES}&_fields=id&per_page=100"
QUARTERS_ASKED = (
    "https://www.example.org/wp-json/wp/v2/pages?parent=31,32"
    "&_fields=link,content,date_gmt&per_page=100"
)


def _quarter(*, year: str, quarter: int, name: str) -> dict[str, object]:
    html = f'<a href="/files/{name}">Assessments {year}: Quarter {quarter} (CSV)</a>'
    return {
        "link": f"https://www.example.org/{year}/q{quarter}/",
        "content": {"rendered": html},
    }


# The quarters' pages of 2026-27, as their year page's children
QUARTER_PAGES: list[object] = [
    _quarter(year="2026-27", quarter=2, name="q2-x1.csv"),
    _quarter(year="2026-27", quarter=1, name="q1-y2.csv"),
]


def _year_pages(*, years: list[object], quarters: list[object]) -> Routes:
    return Routes(
        replies={
            YEARS_ASKED: [_page(body=json.dumps(years).encode(), media_type=JSON)],
            QUARTERS_ASKED: [
                _page(body=json.dumps(quarters).encode(), media_type=JSON)
            ],
        }
    )


def _discover_quarters(*, routes: Routes, into: Path) -> dict[str, str]:
    sleep = sleeper()
    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return discover(
            client=client,
            source=_source(url=None, fetch=FILE),
            keys=QUARTERS,
            into=into,
        )


def test_files_on_the_pages_children_are_found_in_two_requests(
    tmp_path: Path,
) -> None:
    routes = _year_pages(years=[{"id": 32}, {"id": 31}], quarters=QUARTER_PAGES)

    found = _discover_quarters(routes=routes, into=tmp_path)

    assert found == {
        "2026-Q2": "https://www.example.org/files/q1-y2.csv",
        "2026-Q3": "https://www.example.org/files/q2-x1.csv",
    }
    assert routes.downloads() == [YEARS_ASKED, QUARTERS_ASKED]
    assert list(tmp_path.iterdir()) == []


def test_a_source_of_publications_finds_every_file_of_a_quarter(
    tmp_path: Path,
) -> None:
    # Its pattern keys a revision, which its link says it is, apart from the
    # quarter's first file, by the day its page was published, where any
    # other source's listing refuses it
    first = _quarter(year="2026-27", quarter=1, name="q1-y2.csv")
    page = _quarter(year="2026-27", quarter=1, name="q1-revised.csv")
    html = json.dumps(page["content"]).replace(" (CSV)", " (revised 2027-02-11) (CSV)")
    revised = {
        **page,
        "date_gmt": "2027-02-11T09:30:05",
        "content": json.loads(html),
    }
    routes = _year_pages(years=[{"id": 32}, {"id": 31}], quarters=[revised, first])
    sleep = sleeper()

    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        found = discover(
            client=client,
            source=_source(url=None, fetch=PUBLICATIONS),
            keys=QUARTERS,
            into=tmp_path,
        )

    assert found == {
        "2026-Q2": "https://www.example.org/files/q1-y2.csv",
        "2026-Q2-revised-2027-02-11": "https://www.example.org/files/q1-revised.csv",
    }
    assert routes.downloads() == [YEARS_ASKED, QUARTERS_ASKED]


def test_pages_without_children_to_ask_for_fail_the_listing(tmp_path: Path) -> None:
    routes = _year_pages(years=[], quarters=QUARTER_PAGES)

    with pytest.raises(FetchError) as raised:
        _discover_quarters(routes=routes, into=tmp_path)

    assert "answered with no pages, so none has children to ask for" in str(
        raised.value
    )
    assert routes.downloads() == [YEARS_ASKED]


@pytest.mark.parametrize(
    ("quarters", "problem"),
    [
        (
            [QUARTER_PAGES[0]] * MOST_PAGES,
            "answered with 100 pages, as many as WordPress gives at once",
        ),
        ([{"id": 41}], "answered with a page without its link and the html"),
    ],
    ids=["a full answer", "a page of its id alone"],
)
def test_a_childrens_answer_laid_out_otherwise_names_the_url_asked(
    tmp_path: Path, quarters: list[object], problem: str
) -> None:
    # The second request's, not the first's, which asked for ids alone
    routes = _year_pages(years=[{"id": 32}, {"id": 31}], quarters=quarters)

    with pytest.raises(FetchError) as raised:
        _discover_quarters(routes=routes, into=tmp_path)

    assert f"{QUARTERS_ASKED} {problem}" in str(raised.value)

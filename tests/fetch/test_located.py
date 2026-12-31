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
    StaticKeys,
)
from fryer.fetch.errors import FetchError
from fryer.fetch.located import Located, locate

LISTED = "https://www.example.org/items/0001/data"
FETCHED = "https://www.example.org/items/0000/data"
ITEMS = DiscoveredKeys(
    kind="discovered",
    step="month",
    listing=ItemListing(
        kind="arcgis_items",
        url="https://www.example.org/search?f=json",
        media_type="application/json",
        names=("SALES_%b_%Y.zip",),
        file_url="https://www.example.org/items/{item}/data",
        start="2026-11",
    ),
)
LINKS = DiscoveredKeys(
    kind="discovered",
    step="month",
    listing=LinkListing(
        kind="links", url="https://www.example.org/releases", media_type="text/html"
    ),
)
PAGES = DiscoveredKeys(
    kind="discovered",
    step="month",
    listing=PageListing(
        kind="wordpress_pages",
        url="https://www.example.org/wp-json/wp/v2/pages?parent=7",
        media_type="application/json",
        names=("Monthly sales %B %Y",),
        suffix=".csv",
        start="2026-11",
    ),
)
NEWEST = NewestKeys(
    kind="newest",
    listing=NewestListing(
        kind="wordpress_newest",
        url="https://www.example.org/wp-json/wp/v2/pages?include=7",
        media_type="application/json",
        names=("Sales to %B %Y",),
        suffix=".csv",
    ),
)
STATIC = StaticKeys(kind="static", values=("2026-11",))


def _source(*, url: str | None) -> Source:
    return Source(
        fetch="http_zip",
        url=url,
        hosts=("www.example.org",),
        terms="Synthetic test data",
    )


def test_a_source_with_a_url_has_each_key_at_it_whatever_was_listed() -> None:
    source = _source(url="https://www.example.org/files/{key}.zip")

    located = locate(
        source=source, keys=LINKS, key="2026-11", listed=LISTED, fetched=FETCHED
    )

    # Where it was last fetched from goes with it, for a pattern to compare
    assert located == Located(
        key="2026-11",
        url="https://www.example.org/files/2026-11.zip",
        fetched=FETCHED,
    )


def test_a_key_in_a_source_url_is_quoted_whole() -> None:
    source = _source(url="https://www.example.org/files/{key}.zip")

    located = locate(
        source=source, keys=STATIC, key="../x?y=1", listed=None, fetched=None
    )

    assert located.url == "https://www.example.org/files/..%2Fx%3Fy%3D1.zip"


@pytest.mark.parametrize(
    "keys", [ITEMS, PAGES, NEWEST], ids=["items", "pages", "the newest file"]
)
@pytest.mark.parametrize(
    ("listed", "fetched", "url"),
    [
        (LISTED, FETCHED, LISTED),
        (LISTED, None, LISTED),
        (None, FETCHED, FETCHED),
    ],
    ids=["listed and fetched before", "listed alone", "fetched before alone"],
)
def test_a_listed_file_is_where_it_was_listed_last(
    keys: ListedKeys, listed: str | None, fetched: str | None, url: str
) -> None:
    # Where the listing says now, if it said this run; else where it was fetched
    located = locate(
        source=_source(url=None),
        keys=keys,
        key="2026-11",
        listed=listed,
        fetched=fetched,
    )

    assert located == Located(key="2026-11", url=url, fetched=fetched)


@pytest.mark.parametrize(
    "keys", [ITEMS, PAGES, NEWEST], ids=["items", "pages", "the newest file"]
)
def test_a_file_neither_listed_nor_fetched_has_no_url(
    keys: ListedKeys,
) -> None:
    with pytest.raises(FetchError) as raised:
        locate(
            source=_source(url=None),
            keys=keys,
            key="2026-11",
            listed=None,
            fetched=None,
        )

    assert "2026-11 has no url: its source's listing did not offer it" in str(
        raised.value
    )


@pytest.mark.parametrize(
    "keys", [STATIC, LINKS, None], ids=["static keys", "a links listing", "no keys"]
)
def test_any_other_source_without_a_url_fails_whatever_was_fetched_before(
    keys: StaticKeys | DiscoveredKeys | None,
) -> None:
    # Not carried on from the ledger, as a url dropped from a declaration would be
    with pytest.raises(FetchError) as raised:
        locate(
            source=_source(url=None),
            keys=keys,
            key="2026-11",
            listed=LISTED,
            fetched=FETCHED,
        )

    assert "http_zip needs the source's url" in str(raised.value)

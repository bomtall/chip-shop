import json
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

# A synthetic metric's pages, as the UKHSA data dashboard's API writes them,
# shared by the tests of a page, of the fetch that keeps pages and of the build
# that reads them
HOST = "api.example.org"
METRIC = "synthetic_rateByWeek"
SERIES = f"https://{HOST}/metrics/{METRIC}"
# Small pages, so a few records make several
PER_PAGE = 2
# A link no url can be read from, as its host opens a bracket it never closes
NOT_A_URL = f"https://[{HOST}/m?page=2"


def link(*, page: int) -> str:
    # As the API writes one, the first page by no number
    named = "" if page == 1 else f"page={page}&"
    return f"{SERIES}?format=json&{named}page_size={PER_PAGE}"


def links_of(*, page: int, pages: int, count: int) -> dict[str, object]:
    # What page page of pages says of itself: how many records the series
    # holds, and a link to the page either side
    return {
        "count": count,
        "next": link(page=page + 1) if page < pages else None,
        "previous": link(page=page - 1) if page > 1 else None,
    }


def page_of(
    *, links: Mapping[str, object], records: Sequence[object]
) -> dict[str, object]:
    return {**links, "results": records}


def lines(*, pages: Sequence[object]) -> bytes:
    # As ukhsa_paged keeps pages: one to a line, each with nothing between its
    # parts, as the API writes it
    return b"".join(
        json.dumps(page, separators=(",", ":")).encode() + b"\n" for page in pages
    )

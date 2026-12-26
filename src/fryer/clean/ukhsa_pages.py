from typing import TYPE_CHECKING

from fryer.clean.error import CleanError
from fryer.clean.json_records import TextRecords
from fryer.clean.json_text import parsed_page
from fryer.core.ukhsa_page import PageError, check_links, read_page

if TYPE_CHECKING:
    from pathlib import Path

    import polars as pl

    from fryer.core.ukhsa_page import Page


def read_ukhsa_pages(*, path: Path) -> pl.LazyFrame:
    # One page of the UKHSA data dashboard's API to a line, as ukhsa_paged keeps
    # them: how many records the series holds, links to the pages either side,
    # and the page's records. Each field of each record is read as text. Each
    # page must link to the pages kept either side of it, and the records of
    # them all must be as many as each says the series holds, so pages missing,
    # repeated or out of order fail the build. Read a page at a time, so no
    # more than one page's JSON is held at once
    with path.open("rb") as file:
        pages = sum(1 for _ in file)
    records = TextRecords()
    counts: set[int] = set()
    held = 0
    with path.open("rb") as file:
        for number, line in enumerate(file, start=1):
            page = _page(line=line, number=number, pages=pages)
            counts.add(page.links.count)
            held += len(page.records)
            for record in page.records:
                records.add(record=record)
    frame = records.frame()
    if counts != {held}:
        said = ", ".join(str(count) for count in sorted(counts))
        msg = f"the pages hold {held} records, where they say the series holds {said}"
        raise CleanError(msg)
    return frame.lazy()


def _page(*, line: bytes, number: int, pages: int) -> Page:
    try:
        page = read_page(parsed=parsed_page(line=line, number=number))
        check_links(links=page.links, number=number, pages=pages)
    except PageError as error:
        msg = f"page {number} {error}"
        raise CleanError(msg) from error
    return page

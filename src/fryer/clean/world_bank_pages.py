from typing import TYPE_CHECKING

from fryer.clean.error import CleanError
from fryer.clean.json_records import read_records

if TYPE_CHECKING:
    from pathlib import Path

    import polars as pl


def read_world_bank_pages(*, path: Path) -> pl.LazyFrame:
    # One page of the World Bank's Indicators API to a line, as
    # world_bank_paged keeps them: what the page is, then its records. Each
    # field of each record is read as text, a nested object's members as
    # fields of their own. Read a page at a time, so no more than one page's
    # JSON is held at once
    return read_records(path=path, records_of=_records)


def _records(*, page: object, number: int) -> list[object]:
    # The fetch checked what each page says of itself as it kept it, so only
    # the records are read here
    match page:
        case [dict(), list() as records]:
            return records
        case _:
            msg = (
                f"page {number} is not what the World Bank writes: an object that"
                " says what the page is, then a list of its records"
            )
            raise CleanError(msg)

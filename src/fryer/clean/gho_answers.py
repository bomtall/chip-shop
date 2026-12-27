from typing import TYPE_CHECKING

from fryer.clean.error import CleanError
from fryer.clean.json_records import TextRecords
from fryer.clean.json_text import parsed_page

if TYPE_CHECKING:
    from pathlib import Path

    import polars as pl


def read_gho_answers(*, path: Path) -> pl.LazyFrame:
    # One answer of the GHO's OData API to a line, as gho_odata keeps it: an
    # object that counts an indicator's records, then lists them. Each field
    # of each record is read as text. Read an answer at a time, so no more
    # than one answer's JSON is held at once
    records = TextRecords()
    with path.open("rb") as file:
        for number, line in enumerate(file, start=1):
            for record in _records(line=line, number=number):
                records.add(record=record)
    return records.frame().lazy()


def _records(*, line: bytes, number: int) -> list[object]:
    # The fetch checked what the answer says of itself as it kept it. Its
    # count is read again, so an answer cut short at the end of a record,
    # which is still JSON, is never read as the whole
    match parsed_page(line=line, number=number):
        case {"@odata.count": int() as count, "value": list() as records}:
            if len(records) != count:
                msg = (
                    f"page {number} holds {len(records)} records, where it"
                    f" counts {count}"
                )
                raise CleanError(msg)
            return records
        case _:
            msg = (
                f"page {number} is not what the GHO's OData API answers: an"
                " object that counts its records, then lists them"
            )
            raise CleanError(msg)

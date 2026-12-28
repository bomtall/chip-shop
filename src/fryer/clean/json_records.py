from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.json_text import ItemsOf, json_text, page_items

if TYPE_CHECKING:
    from pathlib import Path

# Joins the name of a field holding an object to the names of that object's
# members, as in country.id
NESTED = "."


class TextColumns:
    # The rows read so far, a list of each field's values as the text JSON
    # wrote, for clean_table to cast. The fields are named by the first row,
    # and every other must have them, so one that adds or drops a field is
    # refused rather than read with nulls. A row and its fields are named as
    # the source's are, a record's fields or a feature's properties, in what
    # is refused. The rows are counted apart from the columns, so rows with no
    # fields still make a frame of that many rows

    def __init__(self, *, row: str, fields: str) -> None:
        self._row = row
        self._fields = fields
        self._columns: dict[str, list[str | None]] | None = None
        self._rows = 0

    def add(self, *, values: dict[str, str | None]) -> None:
        if self._columns is None:
            self._columns = {name: [] for name in values}
        if values.keys() != self._columns.keys():
            msg = (
                f"a {self._row}'s {self._fields} are not those of the first {self._row}"
            )
            raise CleanError(msg)
        for name, value in values.items():
            self._columns[name].append(value)
        self._rows += 1

    def frame(self) -> pl.DataFrame:
        if self._columns is None:
            msg = f"the pages hold no {self._row}s"
            raise CleanError(msg)
        return pl.DataFrame(height=self._rows).with_columns(
            pl.Series(name, values, dtype=pl.String)
            for name, values in self._columns.items()
        )


class TextRecords:
    # The records read so far, each field's value as text. A field holding an
    # object is read as a field for each of its members, so a source that
    # nests a code and a name is read as two columns

    def __init__(self) -> None:
        self._columns = TextColumns(row="record", fields="fields")

    def add(self, *, record: object) -> None:
        if not isinstance(record, dict):
            msg = "a record is not a JSON object"
            raise CleanError(msg)
        self._columns.add(values=_flattened(record=record, within=""))

    def frame(self) -> pl.DataFrame:
        return self._columns.frame()


def read_records(*, path: Path, records_of: ItemsOf[object]) -> pl.LazyFrame:
    records = TextRecords()
    for record in page_items(path=path, items_of=records_of):
        records.add(record=record)
    return records.frame().lazy()


def _flattened(*, record: dict[str, object], within: str) -> dict[str, str | None]:
    fields: dict[str, str | None] = {}
    for member, value in record.items():
        name = f"{within}{member}"
        found = (
            _flattened(record=value, within=f"{name}{NESTED}")
            if isinstance(value, dict)
            else {name: json_text(value=value)}
        )
        # A name with the joiner in it could be read twice, once as written
        # and once from an object, and one value would be lost
        twice = sorted(fields.keys() & found.keys())
        if twice:
            msg = f"a record holds {', '.join(twice)} twice"
            raise CleanError(msg)
        fields.update(found)
    return fields

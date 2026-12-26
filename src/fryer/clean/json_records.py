import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.json_text import json_text

# Joins the name of a field holding an object to the names of that object's
# members, as in country.id
NESTED = "."


class TextRecords:
    # The records read so far, a list of each field's values as the text JSON
    # wrote, for clean_table to cast. A field holding an object is read as a
    # field for each of its members, so a source that nests a code and a name
    # is read as two columns. The fields are named by the first record, and
    # every other must have them, so one that adds or drops a field is refused
    # rather than read with nulls

    def __init__(self) -> None:
        self._columns: dict[str, list[str | None]] | None = None

    def add(self, *, record: object) -> None:
        if not isinstance(record, dict):
            msg = "a record is not a JSON object"
            raise CleanError(msg)
        fields = _flattened(record=record, within="")
        if self._columns is None:
            self._columns = {name: [] for name in fields}
        if fields.keys() != self._columns.keys():
            msg = "a record's fields are not those of the first record"
            raise CleanError(msg)
        for name, value in fields.items():
            self._columns[name].append(value)

    def frame(self) -> pl.DataFrame:
        if self._columns is None:
            msg = "the pages hold no records"
            raise CleanError(msg)
        return pl.DataFrame(
            self._columns, schema=dict.fromkeys(self._columns, pl.String)
        )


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

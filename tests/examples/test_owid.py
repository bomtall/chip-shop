import csv
import io
from typing import TYPE_CHECKING

from fryer.core.declaration import DType
from tests.examples.golden import (
    build,
    declared_table,
    every_key,
    fixtures,
    read_golden,
)

if TYPE_CHECKING:
    from pathlib import Path

ASSET = "owid.co2_and_greenhouse_gas_emissions"
KEY = "all"
# No country or aggregate's name starts Fixture, and no country's ISO 3166-1
# code starts ZZ, a range kept for codes of users' own, so no row is real
FAKE_NAME = "Fixture"
FAKE_CODE = "ZZ"
# The entity, the year and its code, then what the measures are divided by;
# the measures follow, in alphabetical order
LEADING = ["country", "year", "iso_code", "population", "gdp"]
EMPTY = ""


def _rows(*, path: Path) -> list[dict[str, str]]:
    text = path.read_text(encoding="utf-8")
    return list(csv.DictReader(io.StringIO(text, newline="")))


def _read(*, text: str, dtype: DType) -> str | int | float | None:
    # What a field is, written as the source writes it
    if text == EMPTY:
        return None
    match dtype:
        case DType.I64:
            return int(text)
        case DType.F64:
            return float(text)
        case _:
            return text


def test_the_fixture_has_no_real_rows() -> None:
    built = every_key(asset=ASSET)

    assert all(name.startswith(FAKE_NAME) for name in built["country"])
    assert all(code.startswith(FAKE_CODE) for code in built["iso_code"].drop_nulls())


def test_the_fixture_is_written_as_the_source_writes_it() -> None:
    # Headed in the declared order, LF line endings, no field quoted, and a
    # float from 1e6 or below 1e-4 written with an exponent
    text = fixtures(asset=ASSET)[KEY].read_bytes().decode("utf-8")
    header = text.partition("\n")[0].split(",")
    measures = header[len(LEADING) :]

    assert header == list(declared_table(asset=ASSET).source_names().values())
    assert header[: len(LEADING)] == LEADING
    assert measures == sorted(measures)
    assert text.endswith("\n")
    assert "\r" not in text
    assert '"' not in text
    assert "e+06," in text
    assert "e-08," in text


def test_every_field_is_read_as_the_number_or_text_it_writes() -> None:
    # An empty field is null, and a float written with an exponent reads as
    # it would written in full
    written = _rows(path=fixtures(asset=ASSET)[KEY])
    built = every_key(asset=ASSET)

    for name, column in declared_table(asset=ASSET).columns.items():
        expected = [_read(text=row[name], dtype=column.dtype) for row in written]
        assert built[name].to_list() == expected, name


def test_a_change_to_one_value_changes_the_hash(tmp_path: Path) -> None:
    raw = fixtures(asset=ASSET)[KEY]
    # The source quotes nothing, so a field is what lies between two commas
    header, first, *rest = raw.read_text(encoding="utf-8").split("\n")
    fields = first.split(",")
    column = header.split(",").index("population")
    fields[column] = str(int(fields[column]) + 1)
    changed = tmp_path / raw.name
    changed.write_text("\n".join([header, ",".join(fields), *rest]), encoding="utf-8")

    content = build(asset=ASSET, key=KEY, raw=changed, location=tmp_path / "store")

    assert content != read_golden(asset=ASSET).content[KEY]

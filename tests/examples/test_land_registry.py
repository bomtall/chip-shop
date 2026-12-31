import csv
import io
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.core.declaration import DType
from tests.examples.golden import (
    build,
    collected,
    declared_table,
    every_key,
    fixtures,
    read_golden,
)
from tests.examples.test_govuk import FAKE_CODE, FAKE_NAME

if TYPE_CHECKING:
    from datetime import date
    from pathlib import Path

    from fryer.core.declaration import Column

ASSET = "land_registry.price_paid"
# No postcode area is ZZ, so no fixture row can be someone's address
FAKE_AREA = "ZZ"
FAKE_ID = "{00000000-0000-4000-8000-"
# The source leaves these empty where a property has none
OFTEN_EMPTY = (
    "postcode",
    "secondary_addressable_object_name",
    "street",
    "locality",
)


def test_the_fixture_has_no_real_rows() -> None:
    sales = every_key(asset=ASSET)

    assert all(code.startswith(FAKE_AREA) for code in sales["postcode"].drop_nulls())
    assert all(sale.startswith(FAKE_ID) for sale in sales["id_transaction"])


def test_fields_the_source_leaves_empty_are_null() -> None:
    sales = every_key(asset=ASSET)

    for name in OFTEN_EMPTY:
        assert sales[name].null_count() > 0, name
    assert sales.drop(OFTEN_EMPTY).null_count().sum_horizontal().item() == 0


def test_a_change_to_one_field_of_the_fixture_changes_its_hash(
    tmp_path: Path,
) -> None:
    original = fixtures(asset=ASSET)["2024"]
    changed = tmp_path / original.name
    text = original.read_text(encoding="utf-8")
    changed.write_text(text.replace('"275000"', '"275001"', 1), encoding="utf-8")

    content = build(asset=ASSET, key="2024", raw=changed, location=tmp_path / "store")

    assert content != read_golden(asset=ASSET).content["2024"]


@pytest.mark.parametrize("key", list(fixtures(asset=ASSET)))
def test_each_key_holds_only_sales_of_its_year(key: str) -> None:
    sales = collected(asset=ASSET, key=key, raw=fixtures(asset=ASSET)[key])

    assert set(sales["date"].dt.year()) == {int(key)}


def test_a_download_cut_off_between_fields_fails_the_build(tmp_path: Path) -> None:
    original = fixtures(asset=ASSET)["2024"]
    cut = tmp_path / original.name
    text = original.read_text(encoding="utf-8")
    # The last two fields of the last row lost, with the comma before them
    cut.write_text(text.rstrip("\n").rsplit(",", 2)[0] + "\n", encoding="utf-8")

    with pytest.raises(pl.exceptions.InvalidOperationError) as raised:
        build(asset=ASSET, key="2024", raw=cut, location=tmp_path / "store")

    assert "a row has fewer than the 16 fields declared" in str(raised.value)


INDEX = "land_registry.house_price_index_by_area"
KEY_ALL = "all"
EMPTY = ""


def _index_rows() -> list[dict[str, str]]:
    text = fixtures(asset=INDEX)[KEY_ALL].read_text(encoding="ascii")
    return list(csv.DictReader(io.StringIO(text, newline="")))


def _read(*, text: str, column: Column) -> str | int | float | date | None:
    # What a field is, written as the source writes it
    if text == EMPTY:
        return None
    match column.dtype:
        case DType.I64:
            return int(text)
        case DType.F64:
            return float(text)
        case DType.DATE if column.time_format is not None:
            written = datetime.strptime(text, column.time_format).replace(tzinfo=UTC)
            return written.date()
        case _:
            # Text is read without spaces around it
            return text.strip()


def test_no_area_of_the_index_fixture_is_real() -> None:
    built = every_key(asset=INDEX)

    assert all(name.startswith(FAKE_NAME) for name in built["area_name"])
    assert all(code[1:3] == FAKE_CODE for code in built["area_code"])


def test_the_index_fixture_is_written_as_the_full_file_is() -> None:
    # Headed in the declared order, LF line endings, no field quoted, ASCII,
    # and a row for each area and month, by the area's name and then the month
    raw = fixtures(asset=INDEX)[KEY_ALL].read_bytes()
    text = raw.decode("ascii")
    header = text.partition("\n")[0].split(",")
    rows = _index_rows()
    order = [(row["RegionName"], row["Date"][6:], row["Date"][3:5]) for row in rows]

    assert header == list(declared_table(asset=INDEX).source_names().values())
    assert text.endswith("\n")
    assert "\r" not in text
    assert '"' not in text
    assert order == sorted(order)


def test_every_field_of_the_index_is_read_as_it_is_written() -> None:
    # An empty field is null, the one name written with a space after it is
    # read without it, as the source's King's Lynn and West Norfolk is, and a
    # month is its first day
    written = _index_rows()
    built = every_key(asset=INDEX)
    table = declared_table(asset=INDEX)
    sources = table.source_names()

    for name, column in table.columns.items():
        expected = [_read(text=row[sources[name]], column=column) for row in written]
        assert built[name].to_list() == expected, name
    assert any(row["RegionName"].endswith(" ") for row in written)


def test_a_change_to_one_value_of_the_index_changes_its_hash(tmp_path: Path) -> None:
    raw = fixtures(asset=INDEX)[KEY_ALL]
    # Nothing is quoted, so a field is what lies between two commas
    header, first, *rest = raw.read_text(encoding="ascii").split("\n")
    fields = first.split(",")
    at = header.split(",").index("AveragePrice")
    fields[at] = str(int(fields[at]) + 1)
    changed = tmp_path / raw.name
    changed.write_text("\n".join([header, ",".join(fields), *rest]), encoding="ascii")

    content = build(asset=INDEX, key=KEY_ALL, raw=changed, location=tmp_path / "store")

    assert content != read_golden(asset=INDEX).content[KEY_ALL]

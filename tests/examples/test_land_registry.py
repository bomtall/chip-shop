from typing import TYPE_CHECKING

import polars as pl
import pytest

from tests.examples.golden import (
    build,
    collected,
    every_key,
    fixtures,
    read_golden,
)

if TYPE_CHECKING:
    from pathlib import Path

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

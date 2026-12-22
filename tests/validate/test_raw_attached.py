import pytest
from pydantic import ValidationError

from fryer.core.declaration import Declaration
from fryer.validate.raw_attached import RawValidatorsError, raw_validators
from fryer.validate.raw_checks import (
    RawFieldCount,
    RawNotEmpty,
    RawNotHtml,
    RawSizeChange,
)
from tests.examples.golden import declaration

# Judged whatever the source holds; a source that names no shrink may shrink
# by half
EVERY = (RawNotEmpty(), RawSizeChange(max_shrink=0.5))

FETCH = {
    "fetch": "http_file",
    "url": "https://data.example.org/sales-{key}.csv",
    "hosts": ["data.example.org"],
    "terms": "https://data.example.org/terms",
}
SOURCE = {
    "name": "example.sales",
    "description": "Synthetic sales.",
    "licence": "OGL-3.0",
    "attribution": "Synthetic",
    "source": FETCH,
    "keys": {"kind": "range", "step": "year", "start": "2020"},
}
TABLE = {
    "primary_key": ["id"],
    "columns": {"id": {"dtype": "str"}, "price": {"dtype": "i64"}},
}


def test_land_registry_is_judged_as_rows_of_its_sixteen_fields() -> None:
    assert raw_validators(
        declaration=declaration(asset="land_registry.price_paid")
    ) == (
        *EVERY,
        RawNotHtml(),
        RawFieldCount(fields=16),
    )


def test_a_table_the_config_builds_has_its_width_judged() -> None:
    declared = Declaration.model_validate({**SOURCE, "table": TABLE})

    assert raw_validators(declaration=declared) == (
        *EVERY,
        RawNotHtml(),
        RawFieldCount(fields=2),
    )


def test_bytes_no_table_is_read_from_are_judged_by_size_alone() -> None:
    declared = Declaration.model_validate(SOURCE)

    assert raw_validators(declaration=declared) == EVERY


def test_a_file_a_build_of_its_own_reads_is_judged_by_size_alone() -> None:
    # The build reads the file as it likes, so no shape is declared for it
    declared = Declaration.model_validate(
        {**SOURCE, "table": TABLE, "build": "fryer.example.sales:parse"}
    )

    assert raw_validators(declaration=declared) == EVERY


def test_a_source_sets_how_far_its_file_may_shrink() -> None:
    source = {**FETCH, "max_shrink": 0.2}
    declared = Declaration.model_validate({**SOURCE, "source": source})

    assert raw_validators(declaration=declared) == (
        RawNotEmpty(),
        RawSizeChange(max_shrink=0.2),
    )


@pytest.mark.parametrize("max_shrink", [0, 1, -0.1, 1.5])
def test_a_shrink_is_a_share_above_none_and_below_all(max_shrink: float) -> None:
    # None would hold every smaller file, and all would hold none
    source = {**FETCH, "max_shrink": max_shrink}

    with pytest.raises(ValidationError) as raised:
        Declaration.model_validate({**SOURCE, "source": source})

    assert "source.max_shrink" in str(raised.value)


def test_an_asset_that_fetches_nothing_has_no_raw_file() -> None:
    declared = Declaration.model_validate(
        {
            **{
                name: SOURCE[name] for name in ("description", "licence", "attribution")
            },
            "name": "derived.sales_by_area",
            "reads": {"example.sales": "same"},
            "build": "fryer.derive.sales:by_area",
            "table": TABLE,
        }
    )

    with pytest.raises(RawValidatorsError) as raised:
        raw_validators(declaration=declared)

    assert "derived.sales_by_area fetches nothing" in str(raised.value)

from typing import TYPE_CHECKING

import pytest

from fryer.run.code import derived_build
from fryer.validate.attached import table_validators
from fryer.validate.kinds import identifier_columns
from fryer.validate.profiler import profile_data
from fryer.validate.validator import Baseline, Subject
from tests.examples.corrupted import Found, judged
from tests.examples.golden import (
    AFTER_EVERY_KEY,
    declaration,
    declared_table,
    derived_inputs,
    derived_keys,
    fixtures,
    input_fixtures,
)

if TYPE_CHECKING:
    from pathlib import Path

ASSET = "derived.price_paid_by_lsoa"
SALES = "land_registry.price_paid"
POSTCODES = "ons.postcode_directory"
KEYS = list(derived_keys(asset=ASSET))
INPUT_KEYS = [
    (read, key)
    for read in (SALES, POSTCODES)
    for key in input_fixtures(asset=ASSET, read=read)
]


def test_each_year_of_sales_reads_the_newest_directory() -> None:
    assert derived_keys(asset=ASSET) == {
        key: {SALES: (key,), POSTCODES: ("2026-11",)} for key in ("2023", "2024")
    }


def test_the_example_brings_sales_of_its_own_and_reads_the_directory_example() -> None:
    # The sales example is at postcodes the directory example does not hold
    assert input_fixtures(asset=ASSET, read=POSTCODES) == fixtures(asset=POSTCODES)
    assert input_fixtures(asset=ASSET, read=SALES) != fixtures(asset=SALES)


@pytest.mark.parametrize(("read", "key"), INPUT_KEYS)
def test_each_input_of_the_example_passes_its_own_checks(
    tmp_path: Path, read: str, key: str
) -> None:
    # So the input is published in a run, and what reads it is built
    raw = input_fixtures(asset=ASSET, read=read)[key]

    found = judged(asset=read, key=key, published=raw, raw=raw, location=tmp_path)

    assert found == Found(failed=frozenset(), build_error=None)


@pytest.mark.parametrize("key", KEYS)
def test_each_key_of_the_example_passes_every_check_against_its_inputs(
    tmp_path: Path, key: str
) -> None:
    table = declared_table(asset=ASSET)
    inputs = derived_inputs(asset=ASSET, key=key, location=tmp_path)
    data = derived_build(declaration=declaration(asset=ASSET)).frame(inputs=inputs)
    subject = Subject(
        asset=ASSET,
        key=key,
        data=data,
        inputs=inputs,
        profile=profile_data(data=data, identifiers=identifier_columns(table=table)),
        baseline=Baseline(previous=None, neighbours=()),
        judged_at=AFTER_EVERY_KEY,
    )

    checks = [
        validator.check(subject=subject)
        for validator in table_validators(table=table, keys=None)
    ]

    assert [check for check in checks if not check.passed] == []
    # Every reconciliation judged something, so none passed by measuring nothing
    assert all(check.measured is not None for check in checks[-3:])

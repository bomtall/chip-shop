from typing import TYPE_CHECKING

import pytest

from tests.examples.corrupted import Found, judged
from tests.examples.derived_checks import (
    CONSERVED,
    derived_checks,
    derived_subject,
    figure_keys,
    measured_nothing,
)
from tests.examples.golden import derived_keys, fixtures, input_fixtures

if TYPE_CHECKING:
    from pathlib import Path

BY_REGION = "derived.price_paid_by_region"
BY_BAND = "derived.price_paid_by_band"
ASSETS = (BY_REGION, BY_BAND)
SALES = "land_registry.price_paid"
POSTCODES = "ons.postcode_directory"
KEYS = [(asset, key) for asset in ASSETS for key in derived_keys(asset=asset)]
INPUT_KEYS = [
    (asset, read, key)
    for asset in ASSETS
    for read in (SALES, POSTCODES)
    for key in input_fixtures(asset=asset, read=read)
]


@pytest.mark.parametrize("asset", ASSETS)
def test_each_year_of_sales_reads_the_newest_directory(asset: str) -> None:
    assert derived_keys(asset=asset) == {
        key: {SALES: (key,), POSTCODES: ("2026-11",)} for key in ("2021", "2022")
    }


@pytest.mark.parametrize("asset", ASSETS)
def test_the_example_brings_sales_of_its_own_and_reads_the_directory_example(
    asset: str,
) -> None:
    # The sales example is at postcodes the directory example does not hold
    assert input_fixtures(asset=asset, read=POSTCODES) == fixtures(asset=POSTCODES)
    assert input_fixtures(asset=asset, read=SALES) != fixtures(asset=SALES)


@pytest.mark.parametrize("asset", ASSETS)
def test_the_example_holds_no_key_a_published_figure_is_of(asset: str) -> None:
    # The figures are of the real data, which a synthetic key could only
    # match by being made to, so each is judged in a key the example lacks
    keys = figure_keys(asset=asset)

    assert keys
    assert not keys & set(derived_keys(asset=asset))


@pytest.mark.parametrize(("asset", "read", "key"), INPUT_KEYS)
def test_each_input_of_the_example_passes_its_own_checks(
    tmp_path: Path, asset: str, read: str, key: str
) -> None:
    # So the input is published in a run, and what reads it is built
    raw = input_fixtures(asset=asset, read=read)[key]

    found = judged(asset=read, key=key, published=raw, raw=raw, location=tmp_path)

    assert found == Found(failed=frozenset(), build_error=None)


@pytest.mark.parametrize(("asset", "key"), KEYS)
def test_each_key_of_the_example_passes_every_check_against_its_inputs(
    tmp_path: Path, asset: str, key: str
) -> None:
    checks = derived_checks(
        subject=derived_subject(asset=asset, key=key, location=tmp_path)
    )

    assert [check for check in checks if not check.passed] == []
    assert measured_nothing(checks=checks, of=CONSERVED) == []

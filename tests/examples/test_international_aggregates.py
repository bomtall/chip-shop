from typing import TYPE_CHECKING

import pytest

from fryer.core.keys import ALL_KEY
from tests.examples.corrupted import Found, judged
from tests.examples.derived_checks import (
    FIGURES,
    derived_checks,
    derived_subject,
    measured_nothing,
)
from tests.examples.golden import (
    declaration,
    derived_keys,
    fixtures,
    input_fixtures,
)

if TYPE_CHECKING:
    from pathlib import Path

# Step 12.5e's aggregates, each one key built from every key of its inputs
ASSETS = (
    "derived.world_development",
    "derived.world_health",
    "derived.world_emissions",
    "derived.real_policy_rates",
    "derived.property_and_credit",
    "derived.europe_prices_and_jobs",
)
INPUT_KEYS = [
    (asset, read, key)
    for asset in ASSETS
    for read in declaration(asset=asset).reads
    for key in input_fixtures(asset=asset, read=read)
]


@pytest.mark.parametrize("asset", ASSETS)
def test_each_aggregate_is_one_key_built_from_every_key_of_its_inputs(
    asset: str,
) -> None:
    reads = declaration(asset=asset).reads

    assert derived_keys(asset=asset) == {
        ALL_KEY: {read: tuple(fixtures(asset=read)) for read in sorted(reads)}
    }


@pytest.mark.parametrize(("asset", "read", "key"), INPUT_KEYS)
def test_each_input_of_the_example_passes_its_own_checks(
    tmp_path: Path, asset: str, read: str, key: str
) -> None:
    # So the input is published in a run, and what reads it is built
    raw = input_fixtures(asset=asset, read=read)[key]

    found = judged(asset=read, key=key, published=raw, raw=raw, location=tmp_path)

    assert found == Found(failed=frozenset(), build_error=None)


@pytest.mark.parametrize("asset", ASSETS)
def test_the_example_passes_every_check_against_its_inputs(
    tmp_path: Path, asset: str
) -> None:
    # A key of all holds every year, so the example's one key is the key a
    # published figure is of: its own inputs hold the row each figure is of,
    # at the figure published, so the check is shown reading the row it names
    checks = derived_checks(
        subject=derived_subject(asset=asset, key=ALL_KEY, location=tmp_path)
    )

    assert [check for check in checks if not check.passed] == []
    assert measured_nothing(checks=checks, of=FIGURES) == []


@pytest.mark.parametrize(
    "asset",
    [asset for asset in ASSETS if asset != "derived.property_and_credit"],
)
def test_the_example_brings_the_rows_its_figures_are_of(asset: str) -> None:
    # The base examples' places are synthetic, so hold no row of a real one
    assert any(
        input_fixtures(asset=asset, read=read) != fixtures(asset=read)
        for read in declaration(asset=asset).reads
    )

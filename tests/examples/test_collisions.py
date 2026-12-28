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
from tests.examples.golden import (
    collected,
    derived_keys,
    every_key,
    fixtures,
    input_fixtures,
)

if TYPE_CHECKING:
    from pathlib import Path

BY_CIRCUMSTANCE = "derived.road_collisions_by_circumstance"
BY_REGION = "derived.road_collisions_by_region"
ASSETS = (BY_CIRCUMSTANCE, BY_REGION)
COLLISIONS = "dft.road_collisions"
POSTCODES = "ons.postcode_directory"
KEYS = [(asset, key) for asset in ASSETS for key in derived_keys(asset=asset)]
# The district the directory example does not name, so a collision in it is
# placed by its LSOA, as one in a district merged since is
UNNAMED = "E06999901"
# The columns that place a collision, which alone the regions example changes
AREAS = (
    "local_authority_ons_district",
    "local_authority_highway",
    "local_authority_highway_current",
    "lsoa_of_accident_location",
)


def test_each_year_of_collisions_is_counted_alone() -> None:
    assert derived_keys(asset=BY_CIRCUMSTANCE) == {
        key: {COLLISIONS: (key,)} for key in ("2024", "2025")
    }


def test_each_year_of_collisions_is_placed_by_the_newest_directory() -> None:
    assert derived_keys(asset=BY_REGION) == {
        key: {COLLISIONS: (key,), POSTCODES: ("2026-11",)} for key in ("2024", "2025")
    }


def test_the_circumstances_are_counted_from_the_collisions_example() -> None:
    assert input_fixtures(asset=BY_CIRCUMSTANCE, read=COLLISIONS) == fixtures(
        asset=COLLISIONS
    )


def test_the_regions_example_brings_collisions_the_directory_example_places() -> None:
    # The collisions example's areas are none the directory example holds
    assert input_fixtures(asset=BY_REGION, read=POSTCODES) == fixtures(asset=POSTCODES)
    own = input_fixtures(asset=BY_REGION, read=COLLISIONS)
    assert own != fixtures(asset=COLLISIONS)
    # The same collisions, in other areas, and one a year in a district the
    # directory does not name, placed by its LSOA
    for key, raw in own.items():
        placed = collected(asset=COLLISIONS, key=key, raw=raw)
        base = every_key(asset=COLLISIONS).filter(collision_year=int(key))
        assert placed.drop(AREAS).equals(base.drop(AREAS))
        assert placed["local_authority_ons_district"].to_list().count(UNNAMED) == 1


@pytest.mark.parametrize("asset", ASSETS)
def test_the_example_holds_no_key_a_published_figure_is_of(asset: str) -> None:
    # The figures are of the real data, which a synthetic key could only
    # match by being made to, so each is judged in a key the example lacks
    keys = figure_keys(asset=asset)

    assert keys
    assert not keys & set(derived_keys(asset=asset))


@pytest.mark.parametrize("key", list(input_fixtures(asset=BY_REGION, read=COLLISIONS)))
def test_each_collisions_input_of_the_example_passes_its_own_checks(
    tmp_path: Path, key: str
) -> None:
    # So the input is published in a run, and what reads it is built
    raw = input_fixtures(asset=BY_REGION, read=COLLISIONS)[key]

    found = judged(asset=COLLISIONS, key=key, published=raw, raw=raw, location=tmp_path)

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

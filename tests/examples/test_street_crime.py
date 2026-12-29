from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.run.code import derived_build
from fryer.ui.crime import AGGREGATES, BY_OUTCOME, BY_REGION, STREET_CRIME
from fryer.validate.attached import table_validators
from fryer.validate.kinds import identifier_columns
from fryer.validate.profiler import profile_data
from fryer.validate.published import PublishedFigure
from fryer.validate.validator import Baseline, Check, Subject, ValidatorName
from tests.examples.corrupted import Found, judged
from tests.examples.golden import (
    AFTER_EVERY_KEY,
    collected,
    declaration,
    declared_table,
    derived_inputs,
    derived_keys,
    fixtures,
    input_fixtures,
)
from tests.examples.test_police import FAKE_ID, FAKE_LSOAS, FAKE_PLACE, FAKE_STREETS
from tests.run.test_discovery import POSTCODES

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from fryer.core.declaration import AssetName

KEYS = [(asset, key) for asset in AGGREGATES for key in derived_keys(asset=asset)]
# The first month an archive was published for, and the year after it
MONTHS = ("2013-12", *(f"2014-{month:02}" for month in range(1, 13)))
INPUT_KEYS = [
    (asset, read, key)
    for asset in AGGREGATES
    for read in (STREET_CRIME, POSTCODES)
    for key in input_fixtures(asset=asset, read=read)
]


def _crimes(*, asset: str) -> pl.DataFrame:
    return pl.concat(
        [
            collected(asset=STREET_CRIME, key=key, raw=raw)
            for key, raw in input_fixtures(asset=asset, read=STREET_CRIME).items()
        ]
    )


@pytest.mark.parametrize("asset", AGGREGATES)
def test_each_year_rolls_up_its_months_and_reads_the_newest_directory(
    asset: str,
) -> None:
    assert derived_keys(asset=asset) == {
        "2013": {STREET_CRIME: MONTHS[:1], POSTCODES: ("2026-11",)},
        "2014": {STREET_CRIME: MONTHS[1:], POSTCODES: ("2026-11",)},
    }


@pytest.mark.parametrize("asset", AGGREGATES)
def test_each_example_brings_the_same_street_crime_of_its_own(asset: str) -> None:
    # In the areas the directory example places, so the dashboard's views of
    # the three agree
    brought = input_fixtures(asset=asset, read=STREET_CRIME)

    assert input_fixtures(asset=asset, read=POSTCODES) == fixtures(asset=POSTCODES)
    assert brought != fixtures(asset=STREET_CRIME)
    assert _crimes(asset=asset).equals(_crimes(asset=BY_REGION))


def test_the_street_crime_brought_has_no_real_rows() -> None:
    crimes = _crimes(asset=BY_REGION)

    assert all(each.startswith(FAKE_ID) for each in crimes["id_crime"].drop_nulls())
    assert all(each.startswith(FAKE_LSOAS) for each in crimes["lsoa_code"].drop_nulls())
    assert all(each.startswith(FAKE_PLACE) for each in crimes["lsoa_name"].drop_nulls())
    located = crimes.filter(pl.col("location") != "No Location")["location"]
    assert all(each.endswith(FAKE_STREETS) for each in located)


def test_the_example_holds_no_key_a_published_figure_is_of() -> None:
    # The figures are of the real data, which a synthetic key could only
    # match by being made to, so each is judged in a key the example lacks
    keys = {
        validator.key
        for asset in AGGREGATES
        for validator in table_validators(table=declared_table(asset=asset), keys=None)
        if isinstance(validator, PublishedFigure)
    }

    assert keys == {"2026"}
    assert not keys & {key for _, key in KEYS}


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
    inputs = derived_inputs(asset=asset, key=key, location=tmp_path)

    checks = _judged(asset=asset, key=key, inputs=inputs)

    assert [check for check in checks if not check.passed] == []
    # Every reconciliation judged something, so none passed by measuring nothing
    assert all(
        check.measured is not None
        for check in checks
        if check.validator is ValidatorName.ROWS_CONSERVED
    )


def test_an_outcome_given_as_empty_rather_than_as_none_fails_the_key(
    tmp_path: Path,
) -> None:
    # As a reader that gave a crime with no outcome an empty one would, which
    # would count anti-social behaviour among the outcomes
    inputs = derived_inputs(asset=BY_OUTCOME, key="2014", location=tmp_path)
    emptied = inputs | {
        STREET_CRIME: inputs[STREET_CRIME].with_columns(
            pl.col("last_outcome_category").fill_null("")
        )
    }

    checks = _judged(asset=BY_OUTCOME, key="2014", inputs=emptied)

    assert [check.validator for check in checks if not check.passed] == [
        ValidatorName.ALLOWED_VALUES
    ]


def _judged(
    *, asset: str, key: str, inputs: Mapping[AssetName, pl.LazyFrame]
) -> list[Check]:
    # Every check the declaration attaches, of the key built from inputs
    table = declared_table(asset=asset)
    data = derived_build(declaration=declaration(asset=asset)).frame(inputs=inputs)
    subject = Subject(
        asset=asset,
        key=key,
        data=data,
        inputs=inputs,
        profile=profile_data(data=data, identifiers=identifier_columns(table=table)),
        baseline=Baseline(previous=None, neighbours=()),
        judged_at=AFTER_EVERY_KEY,
    )
    return [
        validator.check(subject=subject)
        for validator in table_validators(table=table, keys=None)
    ]


def test_the_example_leaves_out_the_crimes_in_no_region(tmp_path: Path) -> None:
    # One in Northern Ireland, which has no LSOAs, and one with no location
    unplaced = 2
    inputs = derived_inputs(asset=BY_REGION, key="2014", location=tmp_path)
    data = derived_build(declaration=declaration(asset=BY_REGION)).frame(inputs=inputs)

    counted = data.select(pl.col("crimes").sum()).collect().item()
    rows = inputs[STREET_CRIME].select(pl.len()).collect().item()

    assert rows - counted == unplaced

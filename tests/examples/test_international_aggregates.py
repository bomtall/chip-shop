from dataclasses import replace
from datetime import date
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.core.keys import ALL_KEY
from fryer.ui.money import EUROPE, PROPERTY, RATES
from fryer.ui.world import DEVELOPMENT, EMISSIONS, HEALTH
from fryer.validate.kinds import identifier_columns
from fryer.validate.profiler import profile_data
from fryer.validate.validator import ValidatorName
from tests.examples.corrupted import Found, judged
from tests.examples.derived_checks import (
    FIGURES,
    derived_checks,
    derived_subject,
    measured_nothing,
)
from tests.examples.golden import (
    declaration,
    declared_table,
    derived_keys,
    fixtures,
    input_fixtures,
)

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.validate.validator import Check, Subject

# Step 12.5e's aggregates, each one key built from every key of its inputs
ASSETS = (
    DEVELOPMENT,
    HEALTH,
    EMISSIONS,
    RATES,
    PROPERTY,
    EUROPE,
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


@pytest.mark.parametrize("asset", ASSETS)
def test_the_example_brings_the_rows_its_figures_are_of(asset: str) -> None:
    # The base examples' places are synthetic, so hold no row of a real one
    assert any(
        input_fixtures(asset=asset, read=read) != fixtures(asset=read)
        for read in declaration(asset=asset).reads
    )


def _failed(*, subject: Subject, data: pl.LazyFrame) -> set[tuple[str, str | None]]:
    # The checks the subject's asset fails of data in place of its own rows
    table = declared_table(asset=subject.asset)
    checks: list[Check] = derived_checks(
        subject=replace(
            subject,
            data=data,
            profile=profile_data(
                data=data, identifiers=identifier_columns(table=table)
            ),
        )
    )
    return {
        (check.validator, check.column_name) for check in checks if not check.passed
    }


def test_inflation_written_as_a_share_of_one_is_caught(tmp_path: Path) -> None:
    # The real data's highest rise, Bulgaria's 547.6 of December 1997, which
    # as a share of one, 5.476, would be within a bound of a few per cent
    subject = derived_subject(asset=EUROPE, key=ALL_KEY, location=tmp_path)
    highest = subject.data.head(1).with_columns(
        geo=pl.lit("BG"), month=pl.lit(date(1997, 12, 1)), inflation=pl.lit(547.6)
    )
    rows = pl.concat([subject.data, highest])

    shared = _failed(subject=subject, data=rows.with_columns(pl.col("inflation") / 100))

    assert (ValidatorName.MAXIMUM, "inflation") not in _failed(
        subject=subject, data=rows
    )
    assert (ValidatorName.MAXIMUM, "inflation") in shared


def test_an_aggregate_taken_for_an_economy_is_caught(tmp_path: Path) -> None:
    # Sub-Saharan Africa, the example's region, made as large as the World
    subject = derived_subject(asset=DEVELOPMENT, key=ALL_KEY, location=tmp_path)
    region = pl.col("economy_code") == "ZG"
    taken = subject.data.with_columns(
        grouping=pl.col("grouping") & ~region,
        population=pl.when(region)
        .then(pl.col("population").max().over("year"))
        .otherwise(pl.col("population")),
    )

    assert (ValidatorName.PARTS_WITHIN_WHOLE, "population") in _failed(
        subject=subject, data=taken
    )


def test_a_quarter_of_the_property_panel_given_twice_fails_its_key(
    tmp_path: Path,
) -> None:
    # As a join that multiplied the panel would give it, which its primary key
    # refuses, so it needs no check of its rows against an input's
    subject = derived_subject(asset=PROPERTY, key=ALL_KEY, location=tmp_path)
    doubled = pl.concat([subject.data, subject.data.head(1)])

    assert _failed(subject=subject, data=subject.data) == set()
    assert (ValidatorName.PRIMARY_KEY_UNIQUE, None) in _failed(
        subject=subject, data=doubled
    )

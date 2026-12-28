from datetime import date
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.derive.uk_economy import Holding, Indicator
from fryer.run.code import derived_build
from fryer.validate.attached import table_validators
from fryer.validate.kinds import identifier_columns
from fryer.validate.profiler import profile_data
from fryer.validate.published import PublishedFigure
from fryer.validate.validator import Baseline, Subject
from tests.examples.corrupted import Found, judged
from tests.examples.golden import (
    AFTER_EVERY_KEY,
    declaration,
    declared_table,
    derived_inputs,
    derived_keys,
    input_fixtures,
)

if TYPE_CHECKING:
    from pathlib import Path

BY_MONTH = "derived.economic_indicators_by_month"
BY_YEAR = "derived.balance_sheet_by_year"
READS = {
    BY_MONTH: {
        "ons.consumer_price_inflation": "mm23",
        "ons.labour_market_statistics": "lms",
        "ons.claimant_count_and_vacancies": "unem",
        "ons.retail_sales": "drsi",
        "ons.producer_price_inflation": "ppi",
    },
    BY_YEAR: {"ons.national_balance_sheet": "nbs"},
}
HELD = {BY_MONTH: frozenset(Indicator), BY_YEAR: frozenset(Holding)}
INPUT_KEYS = [
    (asset, read, key) for asset, reads in READS.items() for read, key in reads.items()
]


def _subject(*, asset: str, location: Path) -> Subject:
    table = declared_table(asset=asset)
    inputs = derived_inputs(asset=asset, key="all", location=location)
    data = derived_build(declaration=declaration(asset=asset)).frame(inputs=inputs)
    return Subject(
        asset=asset,
        key="all",
        data=data,
        inputs=inputs,
        profile=profile_data(data=data, identifiers=identifier_columns(table=table)),
        baseline=Baseline(previous=None, neighbours=()),
        judged_at=AFTER_EVERY_KEY,
    )


@pytest.mark.parametrize("asset", list(READS))
def test_the_one_key_reads_each_dataset_s_one_key(asset: str) -> None:
    assert derived_keys(asset=asset) == {
        "all": {read: (key,) for read, key in READS[asset].items()}
    }


@pytest.mark.parametrize(("asset", "read", "key"), INPUT_KEYS)
def test_each_input_of_the_example_passes_its_own_checks(
    tmp_path: Path, asset: str, read: str, key: str
) -> None:
    # So the input is published in a run, and the aggregate is built from it
    raw = input_fixtures(asset=asset, read=read)[key]

    found = judged(asset=read, key=key, published=raw, raw=raw, location=tmp_path)

    assert found == Found(failed=frozenset(), build_error=None)


@pytest.mark.parametrize("asset", list(READS))
def test_the_example_holds_every_indicator(tmp_path: Path, asset: str) -> None:
    data = _subject(asset=asset, location=tmp_path).data.collect()

    assert set(data["indicator"]) == {str(each) for each in HELD[asset]}


@pytest.mark.parametrize("asset", list(READS))
def test_the_example_passes_every_check_and_measures_each_cited_figure(
    tmp_path: Path, asset: str
) -> None:
    # The one key of each aggregate is the example's too, so the example
    # holds each figure a declaration cites, written as published, and every
    # other value invented: it adds nothing the declaration does not state
    subject = _subject(asset=asset, location=tmp_path)
    validators = table_validators(table=declared_table(asset=asset), keys=None)

    checks = [validator.check(subject=subject) for validator in validators]

    assert [check for check in checks if not check.passed] == []
    cited = [
        (validator, check)
        for validator, check in zip(validators, checks, strict=True)
        if isinstance(validator, PublishedFigure)
    ]
    assert cited
    assert all(
        check.measured is not None
        and float(check.measured) == pytest.approx(validator.published, abs=0.05)
        for validator, check in cited
    )


def test_the_example_leaves_out_the_years_and_quarters_of_each_series(
    tmp_path: Path,
) -> None:
    # The CPI's rate holds 2025 and 2026 Q3 besides its months
    data = _subject(asset=BY_MONTH, location=tmp_path).data

    held = data.filter(pl.col("indicator") == Indicator.CPI_RATE).collect()

    months = set(held["month"])
    assert date(2026, 11, 1) in months
    assert not {date(2025, 1, 1), date(2026, 7, 1)} & months

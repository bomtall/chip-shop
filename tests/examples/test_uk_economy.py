from datetime import date
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.core.keys import ALL_KEY
from fryer.derive.uk_economy import Holding, Indicator
from tests.examples.corrupted import Found, judged
from tests.examples.derived_checks import (
    cited_figures,
    derived_checks,
    derived_subject,
)
from tests.examples.golden import derived_keys, input_fixtures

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


@pytest.mark.parametrize("asset", list(READS))
def test_the_one_key_reads_each_dataset_s_one_key(asset: str) -> None:
    assert derived_keys(asset=asset) == {
        ALL_KEY: {read: (key,) for read, key in READS[asset].items()}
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
    data = derived_subject(asset=asset, key=ALL_KEY, location=tmp_path).data.collect()

    assert set(data["indicator"]) == {str(each) for each in HELD[asset]}


@pytest.mark.parametrize("asset", list(READS))
def test_the_example_passes_every_check_and_measures_each_cited_figure(
    tmp_path: Path, asset: str
) -> None:
    # The one key of each aggregate is the example's too, so the example
    # holds each figure a declaration cites, written as published, and every
    # other value invented: it adds nothing the declaration does not state
    subject = derived_subject(asset=asset, key=ALL_KEY, location=tmp_path)

    checks = derived_checks(subject=subject)

    assert [check for check in checks if not check.passed] == []
    cited = [
        (figure, figure.check(subject=subject)) for figure in cited_figures(asset=asset)
    ]
    assert cited
    assert all(
        check.measured is not None
        and float(check.measured) == pytest.approx(figure.published, abs=0.05)
        for figure, check in cited
    )


def test_the_example_leaves_out_the_years_and_quarters_of_each_series(
    tmp_path: Path,
) -> None:
    # The CPI's rate holds 2025 and 2026 Q3 besides its months
    data = derived_subject(asset=BY_MONTH, key=ALL_KEY, location=tmp_path).data

    held = data.filter(pl.col("indicator") == Indicator.CPI_RATE).collect()

    months = set(held["month"])
    assert date(2026, 11, 1) in months
    assert not {date(2025, 1, 1), date(2026, 7, 1)} & months

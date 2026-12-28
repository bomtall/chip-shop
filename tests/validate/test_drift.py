import math
from dataclasses import replace
from typing import TYPE_CHECKING

import polars as pl
import pytest
from pydantic import ValidationError

from fryer.validate.distribution import Mean
from fryer.validate.drift import Change
from fryer.validate.validator import Baseline, Check, ValidatorName
from tests.validate.subjects import subject_of

if TYPE_CHECKING:
    from fryer.validate.profile import Profile

# Drift is judged the same way for every statistic, so the mean stands for all
MEAN = Mean(
    column="price",
    low=0,
    high=1000,
    change=Change.SHARE,
    max_change=0.1,
    minimum_baseline=3,
)


def _prices(*prices: float) -> pl.DataFrame:
    return pl.DataFrame({"price": list(prices)})


def _profiles(*data: pl.DataFrame) -> tuple[Profile, ...]:
    return tuple(subject_of(data=each).profile for each in data)


def _check(*, mean: Mean, price: float, baseline: tuple[pl.DataFrame, ...]) -> Check:
    neighbours = Baseline(previous=None, neighbours=_profiles(*baseline))
    subject = replace(subject_of(data=_prices(price)), baseline=neighbours)
    return mean.check(subject=subject)


def test_a_key_without_enough_baseline_is_judged_by_its_bounds_alone() -> None:
    check = _check(mean=MEAN, price=500, baseline=(_prices(100), _prices(100)))

    assert check == Check(
        validator=ValidatorName.MEAN,
        column_name="price",
        passed=True,
        measured="500.0",
        expected=(
            "mean from 0.0 to 1000.0, with change judged once 3 baseline keys"
            " hold it, and 2 do"
        ),
    )


def test_a_key_far_from_its_baseline_fails() -> None:
    check = _check(mean=MEAN, price=500, baseline=(_prices(100),) * 3)

    assert check == Check(
        validator=ValidatorName.MEAN,
        column_name="price",
        passed=False,
        measured="500.0",
        expected=(
            "mean from 0.0 to 1000.0, and changed by at most 0.1 of 100.0,"
            " the median of 3 baseline keys"
        ),
    )


def test_the_bounds_still_apply_once_the_baseline_exists() -> None:
    check = _check(mean=MEAN, price=1500, baseline=(_prices(1500),) * 3)

    assert not check.passed


# Bounds declared on a column, which give no drift settings
BOUNDS_ONLY = Mean(
    column="price",
    low=0,
    high=1000,
    change=None,
    max_change=None,
    minimum_baseline=None,
)


@pytest.mark.parametrize(("price", "passed"), [(500.0, True), (1001.0, False)])
def test_without_drift_settings_the_bounds_alone_judge_whatever_the_baseline(
    price: float, *, passed: bool
) -> None:
    check = _check(mean=BOUNDS_ONLY, price=price, baseline=(_prices(100),) * 3)

    assert check.passed is passed
    assert check.expected == "mean from 0.0 to 1000.0"


@pytest.mark.parametrize("missing", ["change", "max_change", "minimum_baseline"])
def test_drift_settings_are_given_all_together(missing: str) -> None:
    settings = {"change": "share", "max_change": 0.1, "minimum_baseline": 3}
    params = {"column": "price", "low": 0, "high": 1, **settings, missing: None}

    with pytest.raises(ValidationError) as raised:
        Mean.model_validate(params)

    assert "go together or not at all" in str(raised.value)


@pytest.mark.parametrize(
    ("price", "passed"), [(50.0, True), (150.0, True), (151.0, False), (49.0, False)]
)
def test_the_change_allowed_is_a_share_of_the_baseline_both_ends_included(
    price: float, *, passed: bool
) -> None:
    halves = Mean(
        column="price",
        low=0,
        high=1000,
        change=Change.SHARE,
        max_change=0.5,
        minimum_baseline=3,
    )

    assert (
        _check(mean=halves, price=price, baseline=(_prices(100),) * 3).passed is passed
    )


def test_the_baseline_is_its_median_so_one_odd_neighbour_does_not_move_it() -> None:
    baseline = (_prices(100), _prices(105), _prices(900))

    check = _check(mean=MEAN, price=104, baseline=baseline)

    assert check.passed
    assert "of 105.0, the median of 3 baseline keys" in check.expected


@pytest.mark.parametrize(
    ("price", "passed"), [(-1.0, True), (1.0, True), (1.5, False), (-1.5, False)]
)
def test_a_change_by_amount_is_in_the_units_of_the_statistic(
    price: float, *, passed: bool
) -> None:
    # Around zero, where a share of the baseline would allow no change at all
    ones = Mean(
        column="price",
        low=-10,
        high=10,
        change=Change.AMOUNT,
        max_change=1,
        minimum_baseline=3,
    )

    check = _check(mean=ones, price=price, baseline=(_prices(0),) * 3)

    assert check.passed is passed
    assert check.expected.endswith(
        "changed by at most 1.0 from 0.0, the median of 3 baseline keys"
    )


def test_a_baseline_of_zero_allows_no_change() -> None:
    baseline = (_prices(0),) * 3

    assert _check(mean=MEAN, price=0, baseline=baseline).passed
    assert not _check(mean=MEAN, price=1, baseline=baseline).passed


def test_the_previous_version_counts_with_the_neighbours() -> None:
    # Two neighbours alone are too few; the previous version makes three
    previous, *neighbours = _profiles(_prices(100), _prices(100), _prices(100))
    baseline = Baseline(previous=previous, neighbours=tuple(neighbours))
    subject = replace(subject_of(data=_prices(500)), baseline=baseline)

    check = MEAN.check(subject=subject)

    assert not check.passed
    assert check.expected.endswith("the median of 3 baseline keys")


def test_a_baseline_key_without_the_statistic_does_not_count() -> None:
    nulls = pl.DataFrame({"price": [None]}, schema={"price": pl.Float64})
    baseline = (_prices(100), _prices(100), nulls, pl.DataFrame({"other": [1.0]}))

    check = _check(mean=MEAN, price=500, baseline=baseline)

    assert check.passed
    assert check.expected.endswith("and 2 do")


def test_a_key_with_nothing_to_measure_passes_whatever_its_baseline() -> None:
    nulls = pl.DataFrame({"price": [None]}, schema={"price": pl.Float64})
    subject = replace(
        subject_of(data=nulls),
        baseline=Baseline(previous=None, neighbours=_profiles(_prices(100)) * 3),
    )

    check = MEAN.check(subject=subject)

    assert check.passed
    assert check.measured is None


@pytest.mark.parametrize(
    ("low", "high"), [(10.0, 1.0), (float("nan"), 1.0), (0.0, float("nan"))]
)
def test_bounds_that_are_not_ordered_are_refused(low: float, high: float) -> None:
    with pytest.raises(ValidationError) as raised:
        Mean(
            column="price",
            low=low,
            high=high,
            change=Change.SHARE,
            max_change=0,
            minimum_baseline=1,
        )

    assert "low must not be above high" in str(raised.value)


def test_a_negative_change_is_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        Mean(
            column="price",
            low=0,
            high=1,
            change=Change.SHARE,
            max_change=-0.1,
            minimum_baseline=1,
        )

    assert "max_change" in str(raised.value)


def test_an_infinite_change_is_refused() -> None:
    # A share of it of a centre of 0 is NaN, which would fail an unchanged value
    with pytest.raises(ValidationError) as raised:
        Mean(
            column="price",
            low=0,
            high=1,
            change=Change.SHARE,
            max_change=math.inf,
            minimum_baseline=1,
        )

    assert "max_change" in str(raised.value)


def test_a_baseline_of_no_keys_is_refused() -> None:
    # Drift must apply at some point, or the bounds would gate a key for ever
    with pytest.raises(ValidationError) as raised:
        Mean(
            column="price",
            low=0,
            high=1,
            change=Change.SHARE,
            max_change=0,
            minimum_baseline=0,
        )

    assert "minimum_baseline" in str(raised.value)


def test_every_threshold_is_required() -> None:
    with pytest.raises(ValidationError) as raised:
        Mean.model_validate({"column": "price", "low": 0, "high": 1})

    assert "max_change" in str(raised.value)
    assert "change" in str(raised.value)
    assert "minimum_baseline" in str(raised.value)

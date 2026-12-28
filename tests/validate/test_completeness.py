import math
from dataclasses import replace
from typing import TYPE_CHECKING

import polars as pl
import pytest
from pydantic import ValidationError

from fryer.validate.completeness import NullRate, NullRateChange, RowCountChange
from fryer.validate.drift import Change
from fryer.validate.registry import load_validator
from fryer.validate.validator import Baseline, Check, ValidatorName
from tests.validate.subjects import SALES, subject_of, with_nulls, without_rows

if TYPE_CHECKING:
    from fryer.validate.validator import Subject

RATE = NullRate(column="street", maximum=0.4)


def test_a_null_rate_within_the_maximum_passes() -> None:
    corrupted = with_nulls(data=SALES, columns=("street",), row=1)

    check = RATE.check(subject=subject_of(data=corrupted))

    assert check == Check(
        validator=ValidatorName.NULL_RATE,
        column_name="street",
        passed=True,
        measured="0.3333333333333333",
        expected="at most 0.4 of rows null",
    )


def test_a_null_rate_above_the_maximum_fails() -> None:
    corrupted = with_nulls(
        data=with_nulls(data=SALES, columns=("street",), row=0),
        columns=("street",),
        row=1,
    )

    check = RATE.check(subject=subject_of(data=corrupted))

    assert not check.passed
    assert check.measured == "0.6666666666666666"


def test_the_maximum_is_inclusive() -> None:
    corrupted = with_nulls(data=SALES.head(2), columns=("street",), row=0)

    assert (
        NullRate(column="street", maximum=0.5)
        .check(subject=subject_of(data=corrupted))
        .passed
    )


def test_a_maximum_of_zero_allows_no_null() -> None:
    corrupted = with_nulls(data=SALES, columns=("street",), row=1)
    strict = NullRate(column="street", maximum=0)

    assert strict.check(subject=subject_of(data=SALES)).passed
    assert not strict.check(subject=subject_of(data=corrupted)).passed


def test_the_rate_is_judged_from_the_profile() -> None:
    corrupted = with_nulls(data=SALES, columns=("street",), row=1)
    subject = without_rows(subject=subject_of(data=corrupted))

    assert RATE.check(subject=subject).measured == "0.3333333333333333"


def test_a_key_without_rows_has_no_nulls() -> None:
    check = RATE.check(subject=subject_of(data=SALES.clear()))

    assert check.passed
    assert check.measured == "0.0"


def test_a_number_that_is_not_finite_is_not_a_null() -> None:
    corrupted = SALES.with_columns(pl.lit(float("nan")).alias("price"))

    check = NullRate(column="price", maximum=0).check(
        subject=subject_of(data=corrupted)
    )

    assert check.passed


def test_a_missing_column_has_no_null_rate() -> None:
    check = RATE.check(subject=subject_of(data=SALES.drop("street")))

    assert not check.passed
    assert check.measured is None


def test_config_becomes_a_null_rate() -> None:
    assert (
        load_validator(
            name=ValidatorName.NULL_RATE, params={"column": "street", "maximum": 0.4}
        )
        == RATE
    )


@pytest.mark.parametrize("maximum", [-0.1, 1.1, float("nan")])
def test_a_maximum_that_is_not_a_share_is_refused(maximum: float) -> None:
    with pytest.raises(ValidationError) as raised:
        NullRate(column="street", maximum=maximum)

    assert "maximum\n" in str(raised.value)


ROWS = RowCountChange(change=Change.SHARE, max_change=0.5)
NULLS = NullRateChange(column="street", change=Change.AMOUNT, max_change=0.2)


def _against(*, data: pl.DataFrame, previous: pl.DataFrame | None) -> Subject:
    # Neighbours far from the key, so a check that read them would fail
    baseline = Baseline(
        previous=None if previous is None else subject_of(data=previous).profile,
        neighbours=(subject_of(data=SALES.head(0)).profile,) * 3,
    )
    return replace(subject_of(data=data), baseline=baseline)


def test_a_row_count_near_the_previous_version_passes() -> None:
    check = ROWS.check(subject=_against(data=SALES, previous=SALES.head(2)))

    assert check == Check(
        validator=ValidatorName.ROW_COUNT_CHANGE,
        column_name=None,
        passed=True,
        measured="3",
        expected="row count changed by at most 0.5 of 2, the previous version's",
    )


def test_a_row_count_far_from_the_previous_version_fails() -> None:
    # Most rows lost, as a truncated download would lose them
    check = ROWS.check(subject=_against(data=SALES.head(1), previous=SALES))

    assert not check.passed
    assert check.measured == "1"


@pytest.mark.parametrize(
    ("rows", "passed"), [(2, True), (6, True), (1, False), (7, False)]
)
def test_the_change_allowed_includes_both_ends(rows: int, *, passed: bool) -> None:
    previous = pl.DataFrame({"sold": [True] * 4})
    data = pl.DataFrame({"sold": [True] * rows})

    assert ROWS.check(subject=_against(data=data, previous=previous)).passed is passed


def test_a_row_count_change_can_be_an_amount() -> None:
    # From an empty previous version, which a share would allow no change from
    rows = RowCountChange(change=Change.AMOUNT, max_change=3)
    empty = SALES.head(0)

    assert rows.check(subject=_against(data=SALES, previous=empty)).passed
    assert not ROWS.check(subject=_against(data=SALES, previous=empty)).passed


def test_a_key_without_a_previous_version_passes_whatever_its_neighbours() -> None:
    for validator in (ROWS, NULLS):
        check = validator.check(subject=_against(data=SALES, previous=None))

        assert check.passed
        assert check.measured is not None
        assert check.expected.endswith("judged once a previous version holds it")


def test_a_null_rate_near_the_previous_version_passes() -> None:
    corrupted = with_nulls(data=SALES, columns=("street",), row=1)
    previous = with_nulls(data=SALES, columns=("street",), row=2)

    check = NULLS.check(subject=_against(data=corrupted, previous=previous))

    assert check == Check(
        validator=ValidatorName.NULL_RATE_CHANGE,
        column_name="street",
        passed=True,
        measured="0.3333333333333333",
        expected=(
            "null rate changed by at most 0.2 from 0.3333333333333333,"
            " the previous version's"
        ),
    )


def test_a_null_rate_far_from_the_previous_version_fails() -> None:
    corrupted = with_nulls(data=SALES, columns=("street",), row=1)

    check = NULLS.check(subject=_against(data=corrupted, previous=SALES))

    assert not check.passed
    assert check.measured == "0.3333333333333333"


def test_a_previous_version_without_the_column_passes() -> None:
    previous = SALES.drop("street")

    check = NULLS.check(subject=_against(data=SALES, previous=previous))

    assert check.passed
    assert check.expected == "null rate judged once a previous version holds it"


def test_an_empty_previous_version_has_no_null_rate_to_change_from() -> None:
    corrupted = with_nulls(data=SALES, columns=("street",), row=1)

    check = NULLS.check(subject=_against(data=corrupted, previous=SALES.head(0)))

    assert check.passed
    assert check.expected == "null rate judged once a previous version holds it"


def test_the_null_rate_change_is_judged_from_the_profiles() -> None:
    corrupted = with_nulls(data=SALES, columns=("street",), row=1)
    subject = without_rows(subject=_against(data=corrupted, previous=SALES))

    assert not NULLS.check(subject=subject).passed


def test_a_missing_column_has_no_null_rate_change() -> None:
    check = NULLS.check(subject=_against(data=SALES.drop("street"), previous=SALES))

    assert not check.passed
    assert check.measured is None


def test_config_becomes_a_change_from_the_previous_version() -> None:
    assert (
        load_validator(
            name=ValidatorName.ROW_COUNT_CHANGE,
            params={"change": "share", "max_change": 0.5},
        )
        == ROWS
    )
    assert (
        load_validator(
            name=ValidatorName.NULL_RATE_CHANGE,
            params={"column": "street", "change": "amount", "max_change": 0.2},
        )
        == NULLS
    )


@pytest.mark.parametrize("max_change", [-1, math.inf])
def test_a_change_from_the_previous_version_out_of_range_is_refused(
    max_change: float,
) -> None:
    # An infinite one would judge a share of a previous 0 as NaN, and fail
    with pytest.raises(ValidationError) as raised:
        RowCountChange(change=Change.SHARE, max_change=max_change)

    assert "max_change\n" in str(raised.value)

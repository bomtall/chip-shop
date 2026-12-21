from dataclasses import replace
from datetime import datetime
from zoneinfo import ZoneInfo

import polars as pl
import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import ValidationError

from fryer.validate.completeness import RowCountBounds
from fryer.validate.profile import FlagProfile, Profile
from fryer.validate.registry import VALIDATORS, load_validator
from fryer.validate.validator import (
    Check,
    Subject,
    SubjectError,
    ValidatorName,
    measured_text,
)
from tests.validate.subjects import JUDGED_AT, NO_BASELINE

BOUNDS = RowCountBounds(low=2, high=4)


def _subject(*, rows: int) -> Subject:
    return Subject(
        asset="example.sales",
        key="2024",
        data=pl.LazyFrame({"sold": [True] * rows}),
        profile=Profile(
            row_count=rows,
            columns={"sold": FlagProfile(count=rows, null_count=0, true_count=rows)},
        ),
        baseline=NO_BASELINE,
        judged_at=JUDGED_AT,
    )


def test_a_row_count_within_bounds_passes() -> None:
    check = BOUNDS.check(subject=_subject(rows=3))

    assert check == Check(
        validator=ValidatorName.ROW_COUNT_BOUNDS,
        column_name=None,
        passed=True,
        measured="3",
        expected="between 2 and 4 rows",
    )


@pytest.mark.parametrize("rows", [2, 4])
def test_the_bounds_are_inclusive(rows: int) -> None:
    assert BOUNDS.check(subject=_subject(rows=rows)).passed


@pytest.mark.parametrize("rows", [0, 1, 5])
def test_a_row_count_outside_bounds_fails(rows: int) -> None:
    check = BOUNDS.check(subject=_subject(rows=rows))

    assert not check.passed
    assert check.measured == str(rows)


def test_config_becomes_a_validator() -> None:
    validator = load_validator(
        name=ValidatorName.ROW_COUNT_BOUNDS, params={"low": 2, "high": 4}
    )

    assert validator == BOUNDS


def test_config_with_an_unknown_parameter_is_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        load_validator(
            name=ValidatorName.ROW_COUNT_BOUNDS,
            params={"low": 2, "high": 4, "hihg": 5},
        )

    assert "hihg\n  Extra inputs are not permitted" in str(raised.value)


def test_config_missing_a_parameter_is_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        load_validator(name=ValidatorName.ROW_COUNT_BOUNDS, params={"low": 2})

    assert "high\n  Field required" in str(raised.value)


def test_config_cannot_name_the_validator_again() -> None:
    with pytest.raises(ValidationError) as raised:
        load_validator(
            name=ValidatorName.ROW_COUNT_BOUNDS,
            params={"name": "something_else", "low": 2, "high": 4},
        )

    assert "name\n  Extra inputs are not permitted" in str(raised.value)


def test_bounds_out_of_order_are_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        RowCountBounds(low=5, high=4)

    assert "low must not be above high, but 5 is above 4" in str(raised.value)


def test_a_negative_bound_is_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        RowCountBounds(low=-1, high=4)

    assert "greater than or equal to 0" in str(raised.value)


def test_a_whole_number_is_measured_without_a_decimal_point() -> None:
    # A waiver names "410000"; printing a count through float would give "410000.0"
    assert measured_text(value=410_000) == "410000"


@given(value=st.floats(allow_nan=False))
def test_measured_text_reads_back_as_the_same_number(value: float) -> None:
    assert float(measured_text(value=value)) == value


def test_every_name_has_a_validator() -> None:
    assert set(VALIDATORS) == set(ValidatorName)


@pytest.mark.parametrize(
    "judged_at",
    [
        pytest.param(datetime(2024, 4, 2, 6, 0), id="no zone"),  # noqa: DTZ001 - a time without a zone, to be refused
        pytest.param(
            datetime(2024, 1, 2, 6, 0, tzinfo=ZoneInfo("Europe/London")),
            id="at zero only in winter",
        ),
    ],
)
def test_a_key_is_judged_at_a_time_in_utc(judged_at: datetime) -> None:
    with pytest.raises(SubjectError) as raised:
        replace(_subject(rows=1), judged_at=judged_at)

    assert "a key is judged at a time in UTC, but 2024-" in str(raised.value)

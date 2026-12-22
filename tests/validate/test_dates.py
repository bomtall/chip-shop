from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING

import polars as pl
import pytest
from pydantic import ValidationError

from fryer.validate.dates import (
    DateRange,
    Freshness,
    Interval,
    NoDateGaps,
    NotInTheFuture,
)
from fryer.validate.registry import load_validator
from fryer.validate.validator import Check, ValidatorName
from tests.validate.subjects import SALES, subject_of, with_nulls, without_rows

if TYPE_CHECKING:
    from fryer.validate.validator import Subject

RANGE = DateRange(
    column="sold_on", earliest=date(2024, 1, 1), latest=date(2024, 12, 31)
)
MONTHLY = NoDateGaps(column="sold_on", interval=Interval.MONTH)


def _sold_on(*days: date | None) -> pl.DataFrame:
    return pl.DataFrame({"sold_on": list(days)}, schema={"sold_on": pl.Date})


def _judged(*, data: pl.DataFrame, key: str) -> Subject:
    # Judged on JUDGED_AT's day, 2024-04-02
    return replace(subject_of(data=data), key=key)


def test_dates_within_the_range_pass() -> None:
    check = RANGE.check(subject=subject_of(data=SALES))

    assert check == Check(
        validator=ValidatorName.DATE_RANGE,
        column_name="sold_on",
        passed=True,
        measured="2024-01-31 to 2024-03-01",
        expected="dates from 2024-01-01 to 2024-12-31",
    )


@pytest.mark.parametrize("corrupt", [date(2023, 12, 31), date(2025, 1, 1)])
def test_a_date_outside_the_range_fails(corrupt: date) -> None:
    corrupted = SALES.with_columns(
        pl.when(pl.int_range(pl.len()) == 1)
        .then(corrupt)
        .otherwise(pl.col("sold_on"))
        .alias("sold_on")
    )

    check = RANGE.check(subject=subject_of(data=corrupted))

    assert not check.passed
    assert check.measured is not None
    assert str(corrupt) in check.measured


def test_the_range_is_inclusive() -> None:
    edges = _sold_on(date(2024, 1, 1), date(2024, 12, 31))

    assert RANGE.check(subject=subject_of(data=edges)).passed


def test_a_datetime_is_judged_by_its_day_in_utc() -> None:
    # Late on the last day in UTC, though already the next day in Europe
    late = pl.DataFrame(
        {"recorded_at": [datetime(2024, 12, 31, 23, 30, tzinfo=UTC)]}
    ).with_columns(pl.col("recorded_at").dt.convert_time_zone("Europe/Paris"))
    year = DateRange(
        column="recorded_at", earliest=date(2024, 1, 1), latest=date(2024, 12, 31)
    )

    check = year.check(subject=subject_of(data=late))

    assert check.passed
    assert check.measured == "2024-12-31 to 2024-12-31"


def test_the_range_is_judged_from_the_profile() -> None:
    subject = without_rows(subject=subject_of(data=SALES))

    assert RANGE.check(subject=subject).measured == "2024-01-31 to 2024-03-01"


def test_a_column_of_nulls_has_no_date_outside_the_range() -> None:
    check = RANGE.check(subject=subject_of(data=_sold_on(None)))

    assert check.passed
    assert check.measured is None


def test_a_missing_column_has_no_range() -> None:
    check = RANGE.check(subject=subject_of(data=SALES.drop("sold_on")))

    assert not check.passed
    assert check.measured is None


def test_a_column_that_is_not_a_time_has_no_range() -> None:
    text = DateRange(
        column="street", earliest=date(2024, 1, 1), latest=date(2024, 12, 31)
    )

    check = text.check(subject=subject_of(data=SALES))

    assert not check.passed
    assert check.measured is None


def test_config_becomes_a_date_range() -> None:
    # TOML gives a date as a date; a string in ISO 8601 reads as one too
    params = {"column": "sold_on", "earliest": date(2024, 1, 1), "latest": "2024-12-31"}

    assert load_validator(name=ValidatorName.DATE_RANGE, params=params) == RANGE


def test_a_range_that_ends_before_it_starts_is_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        DateRange(column="sold_on", earliest=date(2024, 2, 1), latest=date(2024, 1, 1))

    assert "2024-02-01 is after 2024-01-01" in str(raised.value)


def test_a_range_of_one_day_holds_that_day() -> None:
    day = date(2024, 3, 31)
    one_day = DateRange(column="sold_on", earliest=day, latest=day)

    assert one_day.check(subject=subject_of(data=_sold_on(day, day))).passed


def test_a_series_without_gaps_passes() -> None:
    check = MONTHLY.check(subject=subject_of(data=SALES))

    assert check == Check(
        validator=ValidatorName.NO_DATE_GAPS,
        column_name="sold_on",
        passed=True,
        measured="0",
        expected=(
            "no month missing across the key's period, or between the first and"
            " the last"
        ),
    )


def test_a_missing_month_fails() -> None:
    corrupted = SALES.filter(pl.col("sold_on") != date(2024, 2, 1))

    check = MONTHLY.check(subject=subject_of(data=corrupted))

    assert not check.passed
    assert check.measured == "1"


@pytest.mark.parametrize(
    ("interval", "days", "missing"),
    [
        (Interval.DAY, (date(2024, 2, 28), date(2024, 3, 2)), 2),
        (Interval.MONTH, (date(2023, 11, 30), date(2024, 2, 1)), 2),
        (Interval.YEAR, (date(2021, 12, 31), date(2024, 1, 1)), 2),
    ],
)
def test_each_interval_counts_the_periods_missing(
    interval: Interval, days: tuple[date, date], missing: int
) -> None:
    series = NoDateGaps(column="sold_on", interval=interval)

    # A key that is not a period, so only the dates bound the series
    check = series.check(subject=_judged(data=_sold_on(*days), key="all"))

    assert check.measured == str(missing)


def test_repeated_dates_and_nulls_leave_no_gap() -> None:
    data = _sold_on(date(2024, 1, 5), date(2024, 1, 20), None, date(2024, 2, 1))

    assert MONTHLY.check(subject=subject_of(data=data)).passed


def test_a_datetime_falls_in_its_period_in_utc() -> None:
    # Midnight on the first in Paris is still the last day of the month before
    # in UTC, so January and February are both there
    times = pl.DataFrame(
        {
            "recorded_at": [
                datetime(2024, 1, 31, 23, 0, tzinfo=UTC),
                datetime(2024, 3, 1, 12, 0, tzinfo=UTC),
            ]
        }
    ).with_columns(pl.col("recorded_at").dt.convert_time_zone("Europe/Paris"))
    series = NoDateGaps(column="recorded_at", interval=Interval.MONTH)

    assert series.check(subject=subject_of(data=times)).measured == "1"


@pytest.mark.parametrize("data", [_sold_on(), _sold_on(None)])
def test_a_column_without_dates_has_no_gap(data: pl.DataFrame) -> None:
    check = MONTHLY.check(subject=subject_of(data=data))

    assert check.passed
    assert check.measured == "0"


@pytest.mark.parametrize(
    "data",
    [SALES.drop("sold_on"), SALES.with_columns(pl.col("sold_on").cast(pl.String))],
)
def test_a_missing_or_untimed_column_has_no_gaps_measured(data: pl.DataFrame) -> None:
    check = MONTHLY.check(subject=subject_of(data=data))

    assert not check.passed
    assert check.measured is None


def test_config_becomes_a_series_check() -> None:
    assert (
        load_validator(
            name=ValidatorName.NO_DATE_GAPS,
            params={"column": "sold_on", "interval": "month"},
        )
        == MONTHLY
    )


def test_an_unknown_interval_is_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        NoDateGaps.model_validate({"column": "sold_on", "interval": "week"})

    assert "interval\n  Input should be 'day', 'month' or 'year'" in str(raised.value)


def test_a_null_inside_the_series_is_not_a_period() -> None:
    corrupted = with_nulls(data=SALES, columns=("sold_on",), row=1)

    assert MONTHLY.check(subject=subject_of(data=corrupted)).measured == "1"


def _over(*, data: pl.DataFrame) -> Subject:
    # The key 2024, judged once the year is over
    return replace(subject_of(data=data), judged_at=datetime(2025, 1, 1, tzinfo=UTC))


@pytest.mark.parametrize(
    ("kept", "missing"),
    [
        pytest.param(range(1, 13), 0, id="every month"),
        pytest.param(range(2, 13), 1, id="no january"),
        pytest.param(range(1, 12), 1, id="no december"),
        pytest.param(range(7, 13), 6, id="no first half"),
        pytest.param(range(1, 7), 6, id="no second half"),
    ],
)
def test_a_past_key_is_judged_across_its_whole_period(
    kept: range, missing: int
) -> None:
    data = _sold_on(*(date(2024, month, 15) for month in kept))

    assert MONTHLY.check(subject=_over(data=data)).measured == str(missing)


def test_a_key_still_filling_is_judged_from_its_start_to_its_latest_date() -> None:
    # Judged on 2024-04-02, so April to December are not yet due, but January was
    no_january = _sold_on(date(2024, 2, 1), date(2024, 3, 1))

    assert MONTHLY.check(subject=subject_of(data=no_january)).measured == "1"


@pytest.mark.parametrize(
    ("judged_on", "missing"),
    [
        pytest.param(date(2024, 3, 31), 0, id="on its last day"),
        pytest.param(date(2024, 4, 1), 1, id="the day after"),
    ],
)
def test_a_key_is_over_the_day_after_its_last_day(
    judged_on: date, missing: int
) -> None:
    daily = NoDateGaps(column="sold_on", interval=Interval.DAY)
    but_the_last = _sold_on(*(date(2024, 3, day) for day in range(1, 31)))
    subject = replace(
        _judged(data=but_the_last, key="2024-03"),
        judged_at=datetime.combine(judged_on, datetime.min.time(), tzinfo=UTC),
    )

    assert daily.check(subject=subject).measured == str(missing)


def test_a_key_that_is_not_a_period_is_bounded_by_its_dates() -> None:
    data = _sold_on(date(2024, 6, 1), date(2024, 7, 1))

    assert MONTHLY.check(subject=_judged(data=data, key="all")).measured == "0"


FUTURE = NotInTheFuture(column="sold_on")


def test_dates_up_to_the_day_judged_pass() -> None:
    check = FUTURE.check(subject=subject_of(data=SALES))

    assert check == Check(
        validator=ValidatorName.NOT_IN_THE_FUTURE,
        column_name="sold_on",
        passed=True,
        measured="2024-03-01",
        expected="no date after 2024-04-02",
    )


def test_a_date_after_the_day_judged_fails() -> None:
    corrupted = SALES.with_columns(
        pl.when(pl.int_range(pl.len()) == 1)
        .then(date(2042, 3, 1))
        .otherwise(pl.col("sold_on"))
        .alias("sold_on")
    )

    check = FUTURE.check(subject=subject_of(data=corrupted))

    assert not check.passed
    assert check.measured == "2042-03-01"


@pytest.mark.parametrize(
    ("latest", "passed"),
    [
        pytest.param(datetime(2024, 4, 2, 23, 59, tzinfo=UTC), True, id="same day"),
        pytest.param(datetime(2024, 4, 3, 0, 0, tzinfo=UTC), False, id="next day"),
    ],
)
def test_a_time_is_judged_by_its_day_in_utc(latest: datetime, *, passed: bool) -> None:
    # In Paris, both are already the day after
    times = pl.DataFrame({"recorded_at": [latest]}).with_columns(
        pl.col("recorded_at").dt.convert_time_zone("Europe/Paris")
    )
    future = NotInTheFuture(column="recorded_at")

    assert future.check(subject=subject_of(data=times)).passed is passed


def test_the_future_is_judged_from_the_profile() -> None:
    subject = without_rows(subject=subject_of(data=SALES))

    assert FUTURE.check(subject=subject).measured == "2024-03-01"


def test_a_column_of_nulls_has_no_date_in_the_future() -> None:
    check = FUTURE.check(subject=subject_of(data=_sold_on(None)))

    assert check.passed
    assert check.measured is None


@pytest.mark.parametrize(
    "data",
    [SALES.drop("sold_on"), SALES.with_columns(pl.col("sold_on").cast(pl.String))],
)
def test_a_missing_or_untimed_column_has_no_latest_date(data: pl.DataFrame) -> None:
    for validator in (FUTURE, FRESH):
        check = validator.check(subject=subject_of(data=data))

        assert not check.passed
        assert check.measured is None


def test_config_becomes_a_future_check() -> None:
    assert (
        load_validator(
            name=ValidatorName.NOT_IN_THE_FUTURE, params={"column": "sold_on"}
        )
        == FUTURE
    )


FRESH = Freshness(column="sold_on", limit=timedelta(days=32))


def test_a_key_that_reaches_within_the_limit_of_the_day_judged_passes() -> None:
    # The key is 2024, which is not over on 2024-04-02
    check = FRESH.check(subject=subject_of(data=SALES))

    assert check == Check(
        validator=ValidatorName.FRESHNESS,
        column_name="sold_on",
        passed=True,
        measured="2024-03-01",
        expected="latest no more than 32 days before 2024-04-02",
    )


def test_a_key_that_stops_short_of_the_limit_fails() -> None:
    # The last month left out, as a partial download would leave it
    corrupted = SALES.filter(pl.col("sold_on") < date(2024, 2, 1))

    check = FRESH.check(subject=subject_of(data=corrupted))

    assert not check.passed
    assert check.measured == "2024-01-31"


def test_the_limit_is_inclusive() -> None:
    stricter = Freshness(column="sold_on", limit=timedelta(days=31))

    assert not stricter.check(subject=subject_of(data=SALES)).passed


@pytest.mark.parametrize(
    ("key", "end"),
    [
        pytest.param("2023", "2023-12-31", id="year"),
        pytest.param("2024-Q1", "2024-03-31", id="quarter"),
        pytest.param("2024-02", "2024-02-29", id="month"),
        pytest.param("2024-03-01", "2024-03-01", id="day"),
        pytest.param("1999-Q4", "1999-12-31", id="last quarter"),
        pytest.param("2023-11", "2023-11-30", id="month of 30 days"),
        pytest.param("2024-Q2", "2024-04-02", id="period not over"),
        pytest.param("all", "2024-04-02", id="not a period"),
    ],
)
def test_a_period_already_over_is_judged_from_its_last_day(key: str, end: str) -> None:
    check = FRESH.check(subject=_judged(data=SALES, key=key))

    assert check.expected.endswith(f"before {end}")


@pytest.mark.parametrize(
    ("key", "end"),
    [
        pytest.param("0001", "0001-12-31", id="first year"),
        pytest.param("9999", "2024-04-02", id="last year"),
        pytest.param("9999-Q4", "2024-04-02", id="last quarter"),
        pytest.param("9999-12", "2024-04-02", id="last month"),
        pytest.param("9999-12-31", "2024-04-02", id="last day"),
    ],
)
def test_a_key_at_either_end_of_the_calendar_is_judged(key: str, end: str) -> None:
    # The last period a key can name has no next period to count back from
    check = FRESH.check(subject=_judged(data=SALES, key=key))

    assert check.expected.endswith(f"before {end}")


def test_a_past_key_is_not_stale_for_being_past() -> None:
    past = _sold_on(date(2023, 6, 1), date(2023, 12, 20))
    week = Freshness(column="sold_on", limit=timedelta(days=14))

    assert week.check(subject=_judged(data=past, key="2023")).passed


def test_freshness_is_judged_from_the_profile() -> None:
    subject = without_rows(subject=subject_of(data=SALES))

    assert FRESH.check(subject=subject).passed


def test_a_column_of_nulls_is_not_stale() -> None:
    check = FRESH.check(subject=subject_of(data=_sold_on(None)))

    assert check.passed
    assert check.measured is None


def test_config_becomes_a_freshness_check() -> None:
    # TOML has no duration, so config writes one in ISO 8601
    assert (
        load_validator(
            name=ValidatorName.FRESHNESS, params={"column": "sold_on", "limit": "P32D"}
        )
        == FRESH
    )


def test_a_limit_of_part_of_a_day_is_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        Freshness(column="sold_on", limit=timedelta(days=1, hours=12))

    assert "limit must be whole days, but 1 day, 12:00:00 is not" in str(raised.value)


def test_a_negative_limit_is_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        Freshness(column="sold_on", limit=timedelta(days=-1))

    assert "limit\n" in str(raised.value)

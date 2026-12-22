from calendar import monthrange
from dataclasses import dataclass
from datetime import date, timedelta
from enum import StrEnum, auto
from typing import TYPE_CHECKING, Self, override

import polars as pl
from pydantic import Field, model_validator

from fryer.core.declaration import Identifier
from fryer.core.period import KeyFormatError, Step, first_day
from fryer.validate.profile import TimeProfile
from fryer.validate.validator import (
    Check,
    Subject,
    Validator,
    ValidatorName,
    measured_text,
)

if TYPE_CHECKING:
    from collections.abc import Mapping


class DateRange(Validator):
    # Judged by whole days in UTC, as the profile holds a date at midnight UTC
    name = ValidatorName.DATE_RANGE

    column: Identifier
    earliest: date
    latest: date

    @model_validator(mode="after")
    def _ordered(self) -> Self:
        if self.earliest > self.latest:
            msg = (
                f"earliest must not be after latest, but {self.earliest} is after"
                f" {self.latest}"
            )
            raise ValueError(msg)
        return self

    @override
    def check(self, *, subject: Subject) -> Check:
        # The profile holds the extremes, so a waiver re-judges with no scan
        profiled = subject.profile.columns.get(self.column)
        if not isinstance(profiled, TimeProfile):
            # None when the column is missing or not a time, which ColumnType names
            return self._checked(passed=False, measured=None)
        if profiled.earliest is None or profiled.latest is None:
            # A column of nulls has no date outside the range
            return self._checked(passed=True, measured=None)
        earliest, latest = profiled.earliest.date(), profiled.latest.date()
        return self._checked(
            passed=self.earliest <= earliest and latest <= self.latest,
            measured=f"{earliest} to {latest}",
        )

    def _checked(self, *, passed: bool, measured: str | None) -> Check:
        return Check(
            validator=self.name,
            column_name=self.column,
            passed=passed,
            measured=measured,
            expected=f"dates from {self.earliest} to {self.latest}",
        )


class Interval(StrEnum):
    DAY = auto()
    MONTH = auto()
    YEAR = auto()


# As polars names a duration
_EVERY: Mapping[Interval, str] = {
    Interval.DAY: "1d",
    Interval.MONTH: "1mo",
    Interval.YEAR: "1y",
}


class NoDateGaps(Validator):
    # A series with a period missing, such as a month a source left out of a
    # yearly file, or a download cut off before the year it holds was over
    name = ValidatorName.NO_DATE_GAPS

    column: Identifier
    interval: Interval

    @override
    def check(self, *, subject: Subject) -> Check:
        profiled = subject.profile.columns.get(self.column)
        missing = (
            self._missing(subject=subject, profiled=profiled)
            if isinstance(profiled, TimeProfile)
            else None
        )
        return Check(
            validator=self.name,
            column_name=self.column,
            # None when the column is missing or not a time, which ColumnType names
            passed=missing == 0,
            measured=None if missing is None else measured_text(value=missing),
            expected=(
                f"no {self.interval} missing across the key's period, or between"
                " the first and the last"
            ),
        )

    def _missing(self, *, subject: Subject, profiled: TimeProfile) -> int:
        if profiled.earliest is None or profiled.latest is None:
            return 0
        earliest, latest = profiled.earliest.date(), profiled.latest.date()
        period = _period(key=subject.key)
        if period is not None:
            # A key that is a period should hold the whole of it, so a period
            # missing at either end of it counts as one between would. One still
            # filling is counted only to its latest date, since how far short of
            # the day judged it may stop is what Freshness judges
            earliest = min(earliest, period.first)
            if subject.judged_at.date() > period.last:
                latest = max(latest, period.last)
        # Taken to UTC first, as the profile takes every time
        periods = (
            pl.col(self.column)
            .cast(pl.Datetime("us", "UTC"))
            .dt.truncate(_EVERY[self.interval])
        )
        # Distinct periods only, so the streaming engine never holds the rows
        found = (
            subject.data.select(periods.drop_nulls().n_unique())
            .collect(engine="streaming")
            .item()
        )
        spanned = _periods(earliest=earliest, latest=latest, interval=self.interval)
        return spanned - found


def _periods(*, earliest: date, latest: date, interval: Interval) -> int:
    # The periods from the first to the last, both counted
    match interval:
        case Interval.DAY:
            return (latest - earliest).days + 1
        case Interval.MONTH:
            return (
                (latest.year - earliest.year) * 12 + latest.month - earliest.month + 1
            )
        case _:  # Interval.YEAR
            return latest.year - earliest.year + 1


@dataclass(frozen=True, kw_only=True)
class _Latest:
    # In UTC; None when the column holds no values, as for a column of nulls
    day: date | None


def _latest(*, subject: Subject, column: str) -> _Latest | None:
    # The profile holds the latest, so a waiver re-judges with no scan; None
    # when the column is missing or not a time, which ColumnType names
    profiled = subject.profile.columns.get(column)
    if not isinstance(profiled, TimeProfile):
        return None
    return _Latest(day=None if profiled.latest is None else profiled.latest.date())


class NotInTheFuture(Validator):
    # Judged by the day in UTC, as DateRange is, so a time later on the day the
    # key is judged passes, and the day after fails
    name = ValidatorName.NOT_IN_THE_FUTURE

    column: Identifier

    @override
    def check(self, *, subject: Subject) -> Check:
        today = subject.judged_at.date()
        latest = _latest(subject=subject, column=self.column)
        if latest is None:
            passed, day = False, None
        else:
            day = latest.day
            passed = day is None or day <= today
        return Check(
            validator=self.name,
            column_name=self.column,
            passed=passed,
            measured=None if day is None else str(day),
            expected=f"no date after {today}",
        )


class Freshness(Validator):
    """Judge that a column reaches within a limit of the latest day it could.

    That day is the day the key is judged, or, for a key that is a period
    already over, such as 2015, the last day of that period, so a past key
    is not stale for being past. A key's publication lag (lag_steps) already
    keeps a period from being a key until its data is out, so the limit is
    only how far short of its period a key's data may stop.
    """

    name = ValidatorName.FRESHNESS

    column: Identifier
    # Whole days, since dates are judged by their day in UTC
    limit: timedelta = Field(ge=timedelta(0))

    @model_validator(mode="after")
    def _whole_days(self) -> Self:
        if self.limit != timedelta(days=self.limit.days):
            msg = f"limit must be whole days, but {self.limit} is not"
            raise ValueError(msg)
        return self

    @override
    def check(self, *, subject: Subject) -> Check:
        end = subject.judged_at.date()
        period = _period(key=subject.key)
        if period is not None:
            end = min(end, period.last)
        latest = _latest(subject=subject, column=self.column)
        if latest is None:
            passed, day = False, None
        else:
            day = latest.day
            # A column with no dates has nothing stale; RowCountBounds and
            # NotNull judge its emptiness
            passed = day is None or end - day <= self.limit
        return Check(
            validator=self.name,
            column_name=self.column,
            passed=passed,
            measured=None if day is None else str(day),
            expected=f"latest no more than {self.limit.days} days before {end}",
        )


@dataclass(frozen=True, kw_only=True)
class _Period:
    first: date
    last: date


def _period(*, key: str) -> _Period | None:
    # The days of a key that is a period; every step writes its keys in its
    # own format, so at most one reads it. None for any other key, such as all
    for step in Step:
        try:
            day = first_day(step=step, key=key)
        except KeyFormatError:
            continue
        return _Period(first=day, last=_period_end(step=step, first=day))
    return None


def _period_end(*, step: Step, first: date) -> date:
    # From the calendar, not the next period's first day, which for 9999
    # cannot be written as a key or a date
    match step:
        case Step.YEAR:
            month = 12
        case Step.QUARTER:
            month = first.month + 2
        case Step.MONTH:
            month = first.month
        case _:  # Step.DAY
            return first
    return date(first.year, month, monthrange(first.year, month)[1])

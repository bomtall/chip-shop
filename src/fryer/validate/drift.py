import statistics
from abc import abstractmethod
from dataclasses import dataclass
from enum import StrEnum, auto
from typing import TYPE_CHECKING, Annotated, Self, override

from pydantic import Field, PositiveInt, model_validator

from fryer.core.declaration import Identifier
from fryer.core.ordered import refuse_unordered
from fryer.validate.validator import Check, Subject, Validator, measured_text

if TYPE_CHECKING:
    from fryer.validate.profile import ColumnProfile, Profile


# A finite bound: a share of an infinite change of a centre of 0 is NaN, which
# would fail even a value that has not changed. A check with no bound on the
# change is one not declared
MaxChange = Annotated[float, Field(ge=0, allow_inf_nan=False)]


class Change(StrEnum):
    # A share of the baseline suits a scale such as a price, which grows over
    # the years; a statistic centred on zero, such as skew, needs an amount
    SHARE = auto()
    AMOUNT = auto()


def allowed_change(*, centre: float, change: Change, max_change: float) -> float:
    # The most a value may be either side of centre
    return max_change * abs(centre) if change is Change.SHARE else max_change


def within_change(
    *, value: float, centre: float, change: Change, max_change: float
) -> bool:
    # Both ends included
    allowed = allowed_change(centre=centre, change=change, max_change=max_change)
    return abs(value - centre) <= allowed


def change_text(*, centre: float, change: Change, max_change: float) -> str:
    joined = "of" if change is Change.SHARE else "from"
    return (
        f"changed by at most {measured_text(value=max_change)} {joined}"
        f" {measured_text(value=centre)}"
    )


@dataclass(frozen=True, kw_only=True)
class Statistic:
    # None when the column holds nothing to measure, such as the mean of nulls
    value: float | None


class Drift(Validator):
    """Judge one statistic of a column by absolute bounds, then by its baseline.

    The bounds always apply, so the first keys of a backfill are gated from
    day one. Once enough baseline keys hold the statistic, it must also stay
    within max_change of their median, as a share of it or as an amount; the
    median rather than the mean, so one odd neighbour does not move it.
    Without drift settings, as bounds declared on a column give it, the
    bounds alone judge it.
    """

    column: Identifier
    low: float
    high: float
    # The drift settings, given all together or all as None; required either
    # way, so a validator says which it is
    max_change: MaxChange | None
    change: Change | None
    minimum_baseline: PositiveInt | None

    @model_validator(mode="after")
    def _ordered(self) -> Self:
        refuse_unordered(low=self.low, high=self.high)
        return self

    @model_validator(mode="after")
    def _drift_whole(self) -> Self:
        settings = (self.max_change, self.change, self.minimum_baseline)
        if len({setting is None for setting in settings}) > 1:
            msg = "max_change, change and minimum_baseline go together or not at all"
            raise ValueError(msg)
        return self

    @abstractmethod
    def _statistic(self, *, profiled: ColumnProfile) -> Statistic | None:
        """Read the statistic, or None when the column is not of its kind."""

    def _label(self) -> str:
        return self.name.replace("_", " ")

    def _measured(self, *, profile: Profile) -> Statistic | None:
        # The profile holds every statistic, so a waiver re-judges with no scan
        profiled = profile.columns.get(self.column)
        return None if profiled is None else self._statistic(profiled=profiled)

    @override
    def check(self, *, subject: Subject) -> Check:
        measured = self._measured(profile=subject.profile)
        baseline = self._baseline(profiles=subject.baseline.profiles())
        centre = (
            statistics.median(baseline)
            if self.minimum_baseline is not None
            and len(baseline) >= self.minimum_baseline
            else None
        )
        if measured is None:
            # A missing column, or one of another kind, which ColumnType names
            passed, value = False, None
        elif measured.value is None:
            passed, value = True, None
        else:
            value = measured.value
            passed = self.low <= value <= self.high and self._within(
                value=value, centre=centre
            )
        return Check(
            validator=self.name,
            column_name=self.column,
            passed=passed,
            measured=None if value is None else measured_text(value=value),
            expected=self._expected(centre=centre, keys=len(baseline)),
        )

    def _within(self, *, value: float, centre: float | None) -> bool:
        # No centre until enough baseline keys hold the statistic, and none
        # ever without drift settings, which _drift_whole gives all or none of
        if centre is None or self.change is None or self.max_change is None:
            return True
        return within_change(
            value=value, centre=centre, change=self.change, max_change=self.max_change
        )

    def _baseline(self, *, profiles: tuple[Profile, ...]) -> list[float]:
        # Only the keys that hold the statistic count towards the minimum
        measured = (self._measured(profile=profile) for profile in profiles)
        return [
            statistic.value
            for statistic in measured
            if statistic is not None and statistic.value is not None
        ]

    def _expected(self, *, centre: float | None, keys: int) -> str:
        bounds = (
            f"{self._label()} from {measured_text(value=self.low)}"
            f" to {measured_text(value=self.high)}"
        )
        if (
            self.change is None
            or self.max_change is None
            or self.minimum_baseline is None
        ):
            return bounds
        if centre is None:
            return (
                f"{bounds}, with change judged once {self.minimum_baseline}"
                f" baseline keys hold it, and {keys} do"
            )
        changed = change_text(
            centre=centre, change=self.change, max_change=self.max_change
        )
        return f"{bounds}, and {changed}, the median of {keys} baseline keys"

from typing import Self, override

import polars as pl
from pydantic import model_validator

from fryer.core.declaration import Identifier
from fryer.core.ordered import refuse_unordered
from fryer.validate.profile import IdentifierProfile, NumberProfile, TextProfile
from fryer.validate.validator import (
    Check,
    Subject,
    TextValues,
    Validator,
    ValidatorName,
    measured_text,
)


class ValueRange(Validator):
    # A side with no bound is given as inf, which TOML can write
    name = ValidatorName.VALUE_RANGE

    column: Identifier
    low: float
    high: float

    @model_validator(mode="after")
    def _ordered(self) -> Self:
        refuse_unordered(low=self.low, high=self.high)
        return self

    @override
    def check(self, *, subject: Subject) -> Check:
        # The profile holds the extremes, so a waiver re-judges with no scan
        profiled = subject.profile.columns.get(self.column)
        if not isinstance(profiled, NumberProfile | IdentifierProfile):
            # None when the column is missing or not a number, which ColumnType names
            return self._checked(passed=False, measured=None)
        # NaN and infinity are within no range: they are a broken calculation
        non_finite = (
            profiled.non_finite_count if isinstance(profiled, NumberProfile) else 0
        )
        within = (
            profiled.minimum is None
            or profiled.maximum is None
            or (self.low <= profiled.minimum and profiled.maximum <= self.high)
        )
        return self._checked(
            passed=within and not non_finite,
            measured=_extremes(profiled=profiled, non_finite=non_finite),
        )

    def _checked(self, *, passed: bool, measured: str | None) -> Check:
        return Check(
            validator=self.name,
            column_name=self.column,
            passed=passed,
            measured=measured,
            expected=(
                f"values from {measured_text(value=self.low)}"
                f" to {measured_text(value=self.high)}"
            ),
        )


def _extremes(
    *, profiled: NumberProfile | IdentifierProfile, non_finite: int
) -> str | None:
    parts: list[str] = []
    if profiled.minimum is not None and profiled.maximum is not None:
        low, high = profiled.minimum, profiled.maximum
        parts.append(f"{measured_text(value=low)} to {measured_text(value=high)}")
    if non_finite:
        parts.append(f"{non_finite} not finite")
    # None for a column of nulls, which has no value outside the range
    return ", ".join(parts) or None


class AllowedValues(Validator):
    name = ValidatorName.ALLOWED_VALUES

    column: Identifier
    allowed: TextValues

    @override
    def check(self, *, subject: Subject) -> Check:
        profiled = subject.profile.columns.get(self.column)
        outside = (
            self._outside(data=subject.data, profiled=profiled)
            if isinstance(profiled, TextProfile)
            else None
        )
        return Check(
            validator=self.name,
            column_name=self.column,
            # None when the column is missing or not text, which ColumnType names
            passed=outside == 0,
            measured=None if outside is None else measured_text(value=outside),
            expected=f"only the values {', '.join(self.allowed)}",
        )

    def _outside(self, *, data: pl.LazyFrame, profiled: TextProfile) -> int:
        # The rows whose value is not allowed; a null is NotNull's to judge
        if profiled.counts is not None:
            # An enum's profile counts its values, so a waiver re-judges with no scan
            return sum(
                count
                for value, count in profiled.counts.items()
                if value not in self.allowed
            )
        allowed = pl.col(self.column).cast(pl.String).is_in(self.allowed)
        # is_in is null for a null, which the sum skips
        return data.select(allowed.not_().sum()).collect(engine="streaming").item()

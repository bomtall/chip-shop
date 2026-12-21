import math
import sys
from abc import abstractmethod
from typing import override

from pydantic import Field

from fryer.validate.drift import Drift, Statistic
from fryer.validate.profile import ColumnProfile, Moments, NumberProfile, TextProfile
from fryer.validate.sketch import median, quantile
from fryer.validate.validator import ValidatorName, measured_text

# Skew and kurtosis are as polars gives them in the profile: the population's,
# and Pearson's kurtosis, which is 3 for a normal distribution


class _NumberDrift(Drift):
    # Of the finite values, as the profile keeps them; ValueRange fails the rest
    @override
    def _statistic(self, *, profiled: ColumnProfile) -> Statistic | None:
        if not isinstance(profiled, NumberProfile):
            return None
        return Statistic(value=self._of(number=profiled))

    @abstractmethod
    def _of(self, *, number: NumberProfile) -> float | None: ...


def _shape(
    *, moments: Moments, moment: float, power: float, scale: float
) -> float | None:
    # A column with any spread has a fourth moment above zero, so a zero one is
    # the profiler's mark that its spread was too small to hold the higher
    # moments, beside zero or beside the values; it never keeps the fourth
    # without the third. A power below a normal float has too few digits to
    # divide by
    if moments.m4 == 0 or power < sys.float_info.min:
        return None
    return scale * moment / power


class Mean(_NumberDrift):
    name = ValidatorName.MEAN

    @override
    def _of(self, *, number: NumberProfile) -> float | None:
        return None if number.moments is None else number.moments.mean


class StandardDeviation(_NumberDrift):
    name = ValidatorName.STANDARD_DEVIATION

    @override
    def _of(self, *, number: NumberProfile) -> float | None:
        moments = number.moments
        return None if moments is None else math.sqrt(moments.m2 / number.count)


class Skew(_NumberDrift):
    name = ValidatorName.SKEW

    @override
    def _of(self, *, number: NumberProfile) -> float | None:
        moments = number.moments
        if moments is None:
            return None
        power = moments.m2 * math.sqrt(moments.m2)
        return _shape(
            moments=moments,
            moment=moments.m3,
            power=power,
            scale=math.sqrt(number.count),
        )


class Kurtosis(_NumberDrift):
    name = ValidatorName.KURTOSIS

    @override
    def _of(self, *, number: NumberProfile) -> float | None:
        moments = number.moments
        if moments is None:
            return None
        power = moments.m2 * moments.m2
        return _shape(
            moments=moments, moment=moments.m4, power=power, scale=number.count
        )


class Minimum(_NumberDrift):
    name = ValidatorName.MINIMUM

    @override
    def _of(self, *, number: NumberProfile) -> float | None:
        return number.minimum


class Maximum(_NumberDrift):
    name = ValidatorName.MAXIMUM

    @override
    def _of(self, *, number: NumberProfile) -> float | None:
        return number.maximum


class Median(_NumberDrift):
    # From the sketch, so within its relative error of the true median, the
    # mean of the middle two values for an even count
    name = ValidatorName.MEDIAN

    @override
    def _of(self, *, number: NumberProfile) -> float | None:
        return median(sketch=number.sketch)


class Quantile(_NumberDrift):
    # From the sketch, so within its relative error of the true quantile
    name = ValidatorName.QUANTILE

    fraction: float = Field(ge=0, le=1)

    @override
    def _label(self) -> str:
        return f"quantile {measured_text(value=self.fraction)}"

    @override
    def _of(self, *, number: NumberProfile) -> float | None:
        return quantile(sketch=number.sketch, fraction=self.fraction)


class DistinctCount(Drift):
    name = ValidatorName.DISTINCT_COUNT

    @override
    def _statistic(self, *, profiled: ColumnProfile) -> Statistic | None:
        if not isinstance(profiled, TextProfile):
            return None
        # A key's profile always counts them; only a combination of keys does not
        return Statistic(value=profiled.distinct_count)


class CategoryShare(Drift):
    # A share of the values, not the rows, since NullRate judges the nulls
    name = ValidatorName.CATEGORY_SHARE

    category: str

    @override
    def _label(self) -> str:
        return f"share of {self.category}"

    @override
    def _statistic(self, *, profiled: ColumnProfile) -> Statistic | None:
        # Only an enum's profile counts its values, every declared one included,
        # so a category missing from them is one the column cannot hold
        if not isinstance(profiled, TextProfile) or profiled.counts is None:
            return None
        found = profiled.counts.get(self.category)
        if found is None:
            return None
        return Statistic(value=found / profiled.count if profiled.count else None)

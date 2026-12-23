import math
from typing import Self

from pydantic import Field, model_validator

from fryer.core.clock import UtcDatetime
from fryer.core.frozen import FrozenModel
from fryer.validate.sketch import QuantileSketch


class ProfileError(Exception):
    pass


class Moments(FrozenModel):
    # Central moments combine exactly and stably across keys (Pébay, 2008), so an
    # asset's mean, deviation, skew and kurtosis need no rescan; raw power sums
    # lose their precision on values as large as prices
    mean: float
    m2: float = Field(ge=0)
    m3: float
    m4: float = Field(ge=0)


def finite_moments(
    *, column: str, mean: float, m2: float, m3: float, m4: float
) -> Moments:
    # Values far enough apart overflow a float; a moment of infinity or NaN
    # would compare as nothing a validator can judge
    if not all(math.isfinite(moment) for moment in (mean, m2, m3, m4)):
        msg = f"{column} has values too far apart for their moments to fit a float"
        raise ProfileError(msg)
    return Moments(mean=mean, m2=m2, m3=m3, m4=m4)


class NumberProfile(FrozenModel):
    # Finite values only, so the moments and the sketch are of count values
    count: int = Field(ge=0)
    null_count: int = Field(ge=0)
    # NaN and infinity, which no statistic has a meaning for, counted apart from
    # the nulls so a validator can tell a broken calculation from a gap
    non_finite_count: int = Field(ge=0)
    # None when the column holds no finite values
    minimum: float | None
    maximum: float | None
    moments: Moments | None
    sketch: QuantileSketch


class IdentifierProfile(FrozenModel):
    # A whole number that names something, so its mean or spread means nothing;
    # its extremes stay ints, since a float rounds them above 2 ** 53
    count: int = Field(ge=0)
    null_count: int = Field(ge=0)
    # None when the column holds no values
    minimum: int | None
    maximum: int | None


class TimeProfile(FrozenModel):
    count: int = Field(ge=0)
    null_count: int = Field(ge=0)
    # A date is taken as midnight UTC; None when the column holds no values
    earliest: UtcDatetime | None
    latest: UtcDatetime | None


class TextProfile(FrozenModel):
    count: int = Field(ge=0)
    null_count: int = Field(ge=0)
    # None for free text combined across keys: telling which values repeat
    # between keys needs the values themselves
    distinct_count: int | None = Field(ge=0)
    # Lengths in characters; None when the column holds no values
    shortest: int | None
    longest: int | None
    # How often each value occurs, for a column with a fixed set of values, so
    # shares combine across keys; None for free text, which has too many
    counts: dict[str, int] | None


class FlagProfile(FrozenModel):
    count: int = Field(ge=0)
    null_count: int = Field(ge=0)
    true_count: int = Field(ge=0)


class GeometryProfile(FrozenModel):
    count: int = Field(ge=0)
    null_count: int = Field(ge=0)
    # Sizes of a shape's WKB in bytes, which grow with its points, so a shape
    # cut short or a boundary set at another resolution shows; None when the
    # column holds no shapes
    smallest: int | None
    largest: int | None


# Read back as the right class by its fields, which differ between the six
ColumnProfile = (
    NumberProfile
    | IdentifierProfile
    | TimeProfile
    | TextProfile
    | FlagProfile
    | GeometryProfile
)


class Profile(FrozenModel):
    # One key's profile, computed in one pass over its built data
    row_count: int = Field(ge=0)
    columns: dict[str, ColumnProfile]

    @model_validator(mode="after")
    def _every_row_counted(self) -> Self:
        wrong = [
            name
            for name, column in self.columns.items()
            if rows_counted(column=column) != self.row_count
        ]
        if wrong:
            msg = (
                f"values and nulls must add up to the {self.row_count} rows, but do"
                f" not in {', '.join(wrong)}"
            )
            raise ValueError(msg)
        return self


def rows_counted(*, column: ColumnProfile) -> int:
    # Every row is a value, a null or, in a number column, not finite
    counted = column.count + column.null_count
    if isinstance(column, NumberProfile):
        return counted + column.non_finite_count
    return counted

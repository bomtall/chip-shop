from typing import Self

from pydantic import Field, model_validator

from fryer.core.clock import UtcDatetime
from fryer.core.frozen import FrozenModel


class Moments(FrozenModel):
    # Central moments combine exactly and stably across keys (Pébay, 2008), so an
    # asset's mean, deviation, skew and kurtosis need no rescan; raw power sums
    # lose their precision on values as large as prices
    mean: float
    m2: float = Field(ge=0)
    m3: float
    m4: float = Field(ge=0)


class NumberProfile(FrozenModel):
    count: int = Field(ge=0)
    null_count: int = Field(ge=0)
    # None when the column holds no values
    minimum: float | None
    maximum: float | None
    moments: Moments | None


class TimeProfile(FrozenModel):
    count: int = Field(ge=0)
    null_count: int = Field(ge=0)
    # A date is taken as midnight UTC; None when the column holds no values
    earliest: UtcDatetime | None
    latest: UtcDatetime | None


class TextProfile(FrozenModel):
    count: int = Field(ge=0)
    null_count: int = Field(ge=0)
    distinct_count: int = Field(ge=0)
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


# Read back as the right class by its fields, which differ between the four
ColumnProfile = NumberProfile | TimeProfile | TextProfile | FlagProfile


class Profile(FrozenModel):
    # One key's profile, computed in one pass over its built data
    row_count: int = Field(ge=0)
    columns: dict[str, ColumnProfile]

    @model_validator(mode="after")
    def _every_row_counted(self) -> Self:
        wrong = [
            name
            for name, column in self.columns.items()
            if column.count + column.null_count != self.row_count
        ]
        if wrong:
            msg = (
                f"values and nulls must add up to the {self.row_count} rows, but do"
                f" not in {', '.join(wrong)}"
            )
            raise ValueError(msg)
        return self

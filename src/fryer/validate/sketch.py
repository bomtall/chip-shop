import bisect
import itertools
import math
from dataclasses import dataclass
from typing import TYPE_CHECKING

import polars as pl
from pydantic import Field, PositiveInt

from fryer.core.frozen import FrozenModel

if TYPE_CHECKING:
    from collections.abc import Iterator

# Every quantile a sketch gives is within 1% of the true value, relative to it.
# Changing it makes new sketches refuse to combine with every stored one
RELATIVE_ERROR = 0.01


def _gamma(*, relative_error: float) -> float:
    return (1 + relative_error) / (1 - relative_error)


# One float, used for every value of every key, so a value lands in the same
# bucket whichever key it is in
_LOG_GAMMA = math.log(_gamma(relative_error=RELATIVE_ERROR))


class SketchError(Exception):
    pass


class QuantileSketch(FrozenModel):
    # A count of values per bucket of a logarithmic scale (DDSketch, Masson, Rim
    # and Lee, 2019). Buckets add, so the sketch of a whole asset is exactly the
    # sum of its keys' sketches, in any order. Bucket i of either sign holds the
    # magnitudes in (gamma ** (i - 1), gamma ** i], so prices from one pound to
    # a billion need about a thousand buckets
    relative_error: float = Field(gt=0, lt=1)
    positive: dict[int, PositiveInt]
    negative: dict[int, PositiveInt]
    zero_count: int = Field(ge=0)


def bucket_counts(*, data: pl.LazyFrame, column: str) -> pl.LazyFrame:
    # A group-by, so it streams; nulls carry no value to count
    value = pl.col(column)
    magnitude = (value.abs().log() / _LOG_GAMMA).ceil()
    return (
        data.select(value)
        .drop_nulls()
        .group_by(
            value.sign().cast(pl.Int8).alias("sign"),
            pl.when(value != 0)
            .then(magnitude)
            .otherwise(0)
            .cast(pl.Int64)
            .alias("index"),
        )
        .agg(pl.len().alias("count"))
    )


def sketch_from_counts(*, counts: pl.DataFrame) -> QuantileSketch:
    # Sorted, so the same values always give the same stored text
    rows = list(counts.sort("sign", "index").iter_rows(named=True))
    return QuantileSketch(
        relative_error=RELATIVE_ERROR,
        positive={row["index"]: row["count"] for row in rows if row["sign"] > 0},
        negative={row["index"]: row["count"] for row in rows if row["sign"] < 0},
        zero_count=sum(row["count"] for row in rows if row["sign"] == 0),
    )


def merge_sketches(*, first: QuantileSketch, second: QuantileSketch) -> QuantileSketch:
    if first.relative_error != second.relative_error:
        msg = (
            "sketches of different accuracy cannot combine, but one is to"
            f" {first.relative_error} and the other to {second.relative_error}"
        )
        raise SketchError(msg)
    return QuantileSketch(
        relative_error=first.relative_error,
        positive=_added(first=first.positive, second=second.positive),
        negative=_added(first=first.negative, second=second.negative),
        zero_count=first.zero_count + second.zero_count,
    )


def quantile(*, sketch: QuantileSketch, fraction: float) -> float | None:
    """Return the value at rank floor(fraction * (count - 1)), counting from 0.

    It is within relative_error of the true value at that rank, as a fraction
    of that value, for one key and for a whole asset alike. Below the smallest
    normal float, about 2.2e-308, add the gap between floats there, 5e-324.
    """
    if not 0 <= fraction <= 1:
        msg = f"a quantile is a fraction from 0 to 1, not {fraction}"
        raise SketchError(msg)
    ranked = _ranked(sketch=sketch)
    if ranked is None:
        return None
    return ranked.at(rank=math.floor(fraction * (ranked.count - 1)))


def median(*, sketch: QuantileSketch) -> float | None:
    """Return the middle value, or the mean of the middle two for an even count.

    Each is within relative_error of its true value, so their mean is too,
    unless one is negative and the other positive. Below the smallest normal
    float, add the gap between floats there, as for a quantile.
    """
    ranked = _ranked(sketch=sketch)
    if ranked is None:
        return None
    middle = (ranked.count - 1) / 2
    lower = ranked.at(rank=math.floor(middle))
    upper = ranked.at(rank=math.ceil(middle))
    # Halved first, since the sum of two values near the largest float overflows
    return lower / 2 + upper / 2


def _added(*, first: dict[int, int], second: dict[int, int]) -> dict[int, int]:
    return {
        index: first.get(index, 0) + second.get(index, 0)
        for index in sorted(first.keys() | second.keys())
    }


@dataclass(frozen=True, kw_only=True)
class _Bucket:
    value: float
    count: int


@dataclass(frozen=True, kw_only=True)
class _Ranked:
    buckets: list[_Bucket]
    # The rank after each bucket's last value, so a rank's bucket is found by
    # bisection
    ends: list[int]

    @property
    def count(self) -> int:
        return self.ends[-1]

    def at(self, *, rank: int) -> float:
        return self.buckets[bisect.bisect_right(self.ends, rank)].value


def _ranked(*, sketch: QuantileSketch) -> _Ranked | None:
    buckets = list(_ascending(sketch=sketch))
    if not buckets:
        return None
    ends = list(itertools.accumulate(bucket.count for bucket in buckets))
    return _Ranked(buckets=buckets, ends=ends)


def _ascending(*, sketch: QuantileSketch) -> Iterator[_Bucket]:
    gamma = _gamma(relative_error=sketch.relative_error)
    # The most negative values are those of largest magnitude
    for index in sorted(sketch.negative, reverse=True):
        value = -_representative(gamma=gamma, index=index)
        yield _Bucket(value=value, count=sketch.negative[index])
    if sketch.zero_count:
        yield _Bucket(value=0.0, count=sketch.zero_count)
    for index in sorted(sketch.positive):
        value = _representative(gamma=gamma, index=index)
        yield _Bucket(value=value, count=sketch.positive[index])


def _representative(*, gamma: float, index: int) -> float:
    # The one value within the relative error of every magnitude in the bucket.
    # Taken from its lower edge, since the upper edge of the top bucket is past
    # the largest float
    return gamma ** (index - 1) * (2 * gamma / (gamma + 1))

import math
import sys
from enum import StrEnum, auto
from typing import TYPE_CHECKING, Any

import polars as pl

from fryer.validate.profile import (
    ColumnProfile,
    FlagProfile,
    GeometryProfile,
    IdentifierProfile,
    Moments,
    NumberProfile,
    Profile,
    ProfileError,
    TextProfile,
    TimeProfile,
    finite_moments,
)
from fryer.validate.sketch import bucket_counts, sketch_from_counts

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.validate.sketch import QuantileSketch


class _Kind(StrEnum):
    NUMBER = auto()
    IDENTIFIER = auto()
    TIME = auto()
    TEXT = auto()
    FLAG = auto()
    SHAPE = auto()


def profile_data(*, data: pl.LazyFrame, identifiers: frozenset[str]) -> Profile:
    """Profile every column of one key's data in one streaming pass over it.

    The identifiers are integer columns that name things, profiled for their
    nulls and exact extremes only.
    """
    schema = data.collect_schema()
    if not schema:
        msg = "a frame with no columns has nothing to profile"
        raise ProfileError(msg)
    _check_identifiers(schema=schema, identifiers=identifiers)
    kinds = {
        name: _Kind.IDENTIFIER if name in identifiers else _kind(name=name, dtype=dtype)
        for name, dtype in schema.items()
    }
    # Cached, so the queries below share one read of the data between them
    prepared = data.select(
        _prepared(name=name, kind=kind) for name, kind in kinds.items()
    ).cache()
    counted = {
        name: _counted(data=prepared, name=name, kind=kind)
        for name, kind in kinds.items()
        if kind is _Kind.NUMBER or isinstance(schema[name], pl.Enum)
    }
    summary = prepared.select(
        pl.struct(
            _summary(name=name, kind=kind).alias(name) for name, kind in kinds.items()
        ).alias("columns"),
        pl.len().alias("rows"),
    )
    first, *rest = pl.collect_all([summary, *counted.values()], engine="streaming")
    frames = dict(zip(counted, rest, strict=True))
    sketches = {
        name: sketch_from_counts(counts=frames[name])
        for name, kind in kinds.items()
        if kind is _Kind.NUMBER
    }
    shares = {
        name: _category_counts(dtype=dtype, counts=frames[name])
        for name, dtype in schema.items()
        if isinstance(dtype, pl.Enum)
    }
    measured = first.row(0, named=True)
    return Profile(
        row_count=measured["rows"],
        columns={
            name: _built(
                name=name,
                kind=kind,
                summary=measured["columns"][name],
                sketches=sketches,
                shares=shares,
            )
            for name, kind in kinds.items()
        },
    )


def _check_identifiers(*, schema: pl.Schema, identifiers: frozenset[str]) -> None:
    missing = sorted(identifiers - schema.keys())
    if missing:
        msg = f"identifiers {', '.join(missing)} are not columns of the data"
        raise ProfileError(msg)
    # Sorted, so the message names them in the same order every run
    wrong = sorted(name for name in identifiers if not schema[name].is_integer())
    if wrong:
        msg = f"identifiers {', '.join(wrong)} are not integer columns"
        raise ProfileError(msg)


def _kind(*, name: str, dtype: pl.DataType) -> _Kind:
    if isinstance(dtype, pl.Boolean):
        return _Kind.FLAG
    if dtype.is_numeric():
        return _Kind.NUMBER
    if isinstance(dtype, pl.Datetime) and dtype.time_zone is None:
        # Read as UTC, it could be an hour out half the year
        msg = f"{name} holds times without a zone, so its times cannot be profiled"
        raise ProfileError(msg)
    if isinstance(dtype, pl.Date | pl.Datetime):
        return _Kind.TIME
    if isinstance(dtype, pl.String | pl.Categorical | pl.Enum):
        return _Kind.TEXT
    # The one binary a table holds is a shape in WKB
    if isinstance(dtype, pl.Binary):
        return _Kind.SHAPE
    msg = f"{name} is {dtype}, which a profile has no statistics for"
    raise ProfileError(msg)


def _prepared(*, name: str, kind: _Kind) -> pl.Expr:
    value = pl.col(name)
    match kind:
        case _Kind.NUMBER:
            return value.cast(pl.Float64)
        case _Kind.TIME:
            # A date is taken as midnight UTC
            return value.cast(pl.Datetime("us", "UTC")).alias(name)
        case _:  # _Kind.IDENTIFIER, _Kind.TEXT, _Kind.FLAG or _Kind.SHAPE
            return value


def _finite(*, name: str) -> pl.Expr:
    # No statistic has a meaning for NaN or infinity, so they are left out of
    # every one as a null would be, and counted apart from the nulls
    value = pl.col(name)
    return pl.when(value.is_finite()).then(value).alias(name)


def _summary(*, name: str, kind: _Kind) -> pl.Expr:
    value = pl.col(name)
    if kind is _Kind.NUMBER:
        return pl.struct(
            _finite(name=name).count().alias("count"),
            value.null_count().alias("null_count"),
            # is_finite is null for a null, which the sum skips
            value.is_finite().not_().sum().alias("non_finite_count"),
            *_statistics(value=_finite(name=name), kind=kind),
        )
    return pl.struct(
        value.count().alias("count"),
        value.null_count().alias("null_count"),
        *_statistics(value=value, kind=kind),
    )


def _statistics(*, value: pl.Expr, kind: _Kind) -> list[pl.Expr]:
    match kind:
        case _Kind.IDENTIFIER:
            return [value.min().alias("minimum"), value.max().alias("maximum")]
        case _Kind.NUMBER:
            return [
                value.min().alias("minimum"),
                value.max().alias("maximum"),
                value.mean().alias("mean"),
                value.var(ddof=0).alias("variance"),
                value.skew().alias("skew"),
                value.kurtosis(fisher=False).alias("kurtosis"),
            ]
        case _Kind.TIME:
            return [value.min().alias("earliest"), value.max().alias("latest")]
        case _Kind.TEXT:
            text = value.cast(pl.String)
            lengths = text.str.len_chars()
            return [
                text.drop_nulls().n_unique().alias("distinct_count"),
                lengths.min().alias("shortest"),
                lengths.max().alias("longest"),
            ]
        case _Kind.FLAG:
            return [value.sum().alias("true_count")]
        case _:  # _Kind.SHAPE
            sizes = value.bin.size()
            return [sizes.min().alias("smallest"), sizes.max().alias("largest")]


def _counted(*, data: pl.LazyFrame, name: str, kind: _Kind) -> pl.LazyFrame:
    if kind is _Kind.NUMBER:
        return bucket_counts(data=data.select(_finite(name=name)), column=name)
    # Named apart from the count, so a column called count does not clash with it
    value = pl.col(name).alias("value")
    return (
        data.select(value).drop_nulls().group_by("value").agg(pl.len().alias("count"))
    )


def _built(
    *,
    name: str,
    kind: _Kind,
    summary: Mapping[str, Any],
    sketches: Mapping[str, QuantileSketch],
    shares: Mapping[str, dict[str, int]],
) -> ColumnProfile:
    match kind:
        case _Kind.NUMBER:
            return NumberProfile(
                count=summary["count"],
                null_count=summary["null_count"],
                non_finite_count=summary["non_finite_count"],
                minimum=summary["minimum"],
                maximum=summary["maximum"],
                moments=_moments(name=name, summary=summary),
                sketch=sketches[name],
            )
        case _Kind.IDENTIFIER:
            return IdentifierProfile.model_validate(summary)
        case _Kind.TIME:
            return TimeProfile.model_validate(summary)
        case _Kind.TEXT:
            # Only an enum declares its values, so only its shares can be compared
            return TextProfile.model_validate({**summary, "counts": shares.get(name)})
        case _Kind.FLAG:
            return FlagProfile.model_validate(summary)
        case _:  # _Kind.SHAPE
            return GeometryProfile.model_validate(summary)


# polars's ratios lose every digit, and come out NaN or infinite, when the
# spread is within a couple of floats of the mean, as for prices a ten-millionth
# of a penny apart near a billion. Sixteen floats is well above where polars
# was seen to fail and far below where a ratio could overflow instead
_ROUNDING_SPREAD = 16


def _moments(*, name: str, summary: Mapping[str, Any]) -> Moments | None:
    count = summary["count"]
    if not count:
        return None
    # polars keeps the central moments as it streams and reports them scaled;
    # undoing the scale keeps their precision. Products, not powers, since a
    # float power raises where a product overflows to infinity
    mean, variance = summary["mean"], summary["variance"]
    rounding = math.sqrt(variance) <= _ROUNDING_SPREAD * math.ulp(mean)
    return finite_moments(
        column=name,
        mean=mean,
        m2=variance * count,
        m3=_unscaled(
            ratio=summary["skew"],
            power=variance * variance**0.5,
            count=count,
            rounding=rounding,
        ),
        m4=_unscaled(
            ratio=summary["kurtosis"],
            power=variance * variance,
            count=count,
            rounding=rounding,
        ),
    )


def _unscaled(*, ratio: float, power: float, count: int, rounding: bool) -> float:
    # A ratio divides by a power of the variance, so polars gives NaN or infinity
    # when that power is zero, or too small for a float, or when the spread is
    # only rounding; the moment then is too small to tell from zero. A ratio
    # that overflowed instead is left for finite_moments to refuse
    if power < sys.float_info.min or (rounding and not math.isfinite(ratio)):
        return 0.0
    return ratio * power * count


def _category_counts(*, dtype: pl.Enum, counts: pl.DataFrame) -> dict[str, int]:
    # Every declared value, even one not seen, so the keys of an asset agree
    found = dict(counts.iter_rows())
    return {category: found.get(category, 0) for category in dtype.categories}

from functools import reduce
from typing import TYPE_CHECKING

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
from fryer.validate.sketch import merge_sketches

if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import datetime


def combine_profiles(*, profiles: Sequence[Profile]) -> Profile:
    """Combine the profiles of an asset's keys into the profile of the asset.

    Counts, extremes, moments and sketches combine exactly, so they equal a
    profile of all the keys' rows at once, up to floating point rounding.
    """
    if not profiles:
        msg = "there are no profiles to combine"
        raise ProfileError(msg)
    return reduce(lambda first, second: _pair(first=first, second=second), profiles)


def _pair(*, first: Profile, second: Profile) -> Profile:
    if first.columns.keys() != second.columns.keys():
        msg = (
            "profiles of different columns cannot combine:"
            f" {', '.join(first.columns)} and {', '.join(second.columns)}"
        )
        raise ProfileError(msg)
    return Profile(
        row_count=first.row_count + second.row_count,
        columns={
            name: _column(name=name, first=column, second=second.columns[name])
            for name, column in first.columns.items()
        },
    )


def _column(*, name: str, first: ColumnProfile, second: ColumnProfile) -> ColumnProfile:
    if isinstance(first, NumberProfile) and isinstance(second, NumberProfile):
        return _numbers(name=name, first=first, second=second)
    if isinstance(first, IdentifierProfile) and isinstance(second, IdentifierProfile):
        return _identifiers(first=first, second=second)
    if isinstance(first, TimeProfile) and isinstance(second, TimeProfile):
        return _times(first=first, second=second)
    if isinstance(first, TextProfile) and isinstance(second, TextProfile):
        return _texts(first=first, second=second)
    if isinstance(first, FlagProfile) and isinstance(second, FlagProfile):
        return _flags(first=first, second=second)
    if isinstance(first, GeometryProfile) and isinstance(second, GeometryProfile):
        return _shapes(first=first, second=second)
    msg = (
        f"{name} cannot combine a {type(first).__name__} with a {type(second).__name__}"
    )
    raise ProfileError(msg)


def _numbers(
    *, name: str, first: NumberProfile, second: NumberProfile
) -> NumberProfile:
    return NumberProfile(
        count=first.count + second.count,
        null_count=first.null_count + second.null_count,
        non_finite_count=first.non_finite_count + second.non_finite_count,
        minimum=_least(first=first.minimum, second=second.minimum),
        maximum=_greatest(first=first.maximum, second=second.maximum),
        moments=_moments(name=name, first=first, second=second),
        sketch=merge_sketches(first=first.sketch, second=second.sketch),
    )


def _identifiers(
    *, first: IdentifierProfile, second: IdentifierProfile
) -> IdentifierProfile:
    return IdentifierProfile(
        count=first.count + second.count,
        null_count=first.null_count + second.null_count,
        minimum=_least(first=first.minimum, second=second.minimum),
        maximum=_greatest(first=first.maximum, second=second.maximum),
    )


def _times(*, first: TimeProfile, second: TimeProfile) -> TimeProfile:
    return TimeProfile(
        count=first.count + second.count,
        null_count=first.null_count + second.null_count,
        earliest=_least(first=first.earliest, second=second.earliest),
        latest=_greatest(first=first.latest, second=second.latest),
    )


def _texts(*, first: TextProfile, second: TextProfile) -> TextProfile:
    counts = (
        None
        if first.counts is None or second.counts is None
        else {
            category: first.counts.get(category, 0) + second.counts.get(category, 0)
            for category in first.counts | second.counts
        }
    )
    return TextProfile(
        count=first.count + second.count,
        null_count=first.null_count + second.null_count,
        # Only counted values show which values the keys share
        distinct_count=None
        if counts is None
        else sum(1 for count in counts.values() if count),
        shortest=_least(first=first.shortest, second=second.shortest),
        longest=_greatest(first=first.longest, second=second.longest),
        counts=counts,
    )


def _flags(*, first: FlagProfile, second: FlagProfile) -> FlagProfile:
    return FlagProfile(
        count=first.count + second.count,
        null_count=first.null_count + second.null_count,
        true_count=first.true_count + second.true_count,
    )


def _shapes(*, first: GeometryProfile, second: GeometryProfile) -> GeometryProfile:
    return GeometryProfile(
        count=first.count + second.count,
        null_count=first.null_count + second.null_count,
        smallest=_least(first=first.smallest, second=second.smallest),
        largest=_greatest(first=first.largest, second=second.largest),
    )


def _moments(
    *, name: str, first: NumberProfile, second: NumberProfile
) -> Moments | None:
    if first.moments is None:
        return second.moments
    if second.moments is None:
        return first.moments
    # Pébay (2008), equation 3.1: the central moments of two sets from theirs,
    # with no sum that grows with the values' size and cancels
    a, b = first.moments, second.moments
    na, nb = first.count, second.count
    n = na + nb
    delta = b.mean - a.mean
    # Products, not powers, since a float power raises where a product overflows
    # to infinity, which finite_moments refuses by name
    delta2 = delta * delta
    return finite_moments(
        column=name,
        mean=a.mean + delta * nb / n,
        m2=a.m2 + b.m2 + delta2 * na * nb / n,
        m3=a.m3
        + b.m3
        + delta2 * delta * na * nb * (na - nb) / n**2
        + 3 * delta * (na * b.m2 - nb * a.m2) / n,
        m4=a.m4
        + b.m4
        + delta2 * delta2 * na * nb * (na**2 - na * nb + nb**2) / n**3
        + 6 * delta2 * (na**2 * b.m2 + nb**2 * a.m2) / n**2
        + 4 * delta * (na * b.m3 - nb * a.m3) / n,
    )


def _least[T: (int, float, datetime)](*, first: T | None, second: T | None) -> T | None:
    return min((value for value in (first, second) if value is not None), default=None)


def _greatest[T: (int, float, datetime)](
    *, first: T | None, second: T | None
) -> T | None:
    return max((value for value in (first, second) if value is not None), default=None)

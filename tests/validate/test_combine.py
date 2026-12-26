import math
import sys
from datetime import UTC, datetime
from fractions import Fraction
from typing import TYPE_CHECKING

import polars as pl
import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from fryer.validate.combine import combine_profiles
from fryer.validate.profile import (
    FlagProfile,
    GeometryProfile,
    IdentifierProfile,
    Moments,
    NumberProfile,
    Profile,
    ProfileError,
    TextProfile,
)
from fryer.validate.profiler import profile_data

if TYPE_CHECKING:
    from collections.abc import Sequence

NO_IDENTIFIERS = frozenset[str]()
# Above 2 ** 53, where a float can no longer hold every whole number
BIG = 2**53

SCHEMA = pl.Schema(
    {
        "uprn": pl.Int64(),
        "price": pl.Float64(),
        "sold_at": pl.Datetime("us", "UTC"),
        "street": pl.String(),
        "tenure": pl.Enum(["F", "L"]),
        "new_build": pl.Boolean(),
    }
)
# Near a billion with a small spread, where raw power sums lose every digit
PRICES = st.floats(min_value=-1e9, max_value=1e9) | st.floats(
    min_value=1e9, max_value=1e9 + 16
)
NON_FINITE = st.sampled_from([float("nan"), float("inf"), -float("inf")])
ROWS = st.fixed_dictionaries(
    {
        "uprn": st.none() | st.integers(min_value=-(2**63), max_value=2**63 - 1),
        "price": st.none() | PRICES | NON_FINITE,
        "sold_at": st.none() | st.datetimes(timezones=st.just(UTC)),
        "street": st.none() | st.text(alphabet="ab", max_size=3),
        "tenure": st.none() | st.sampled_from(["F", "L"]),
        "new_build": st.none() | st.booleans(),
    }
)
KEYS = st.lists(st.lists(ROWS, max_size=6), min_size=1, max_size=4)


def _profile(*, rows: Sequence[dict[str, object]]) -> Profile:
    return profile_data(
        data=pl.LazyFrame(rows, schema=SCHEMA), identifiers=frozenset({"uprn"})
    )


def _exact(*, profile: Profile) -> dict[str, object]:
    # Everything but the floating point moments, and the free text's distinct
    # count, which a combination does not know
    stored = profile.model_dump()
    stored["columns"]["price"].pop("moments")
    stored["columns"]["street"].pop("distinct_count")
    return stored


def _assert_moments(*, moments: Moments | None, values: Sequence[float]) -> None:
    if not values:
        assert moments is None
        return
    assert moments is not None
    exact = [Fraction(value) for value in values]
    mean = sum(exact) / len(exact)
    deviations = [value - mean for value in exact]
    # Stable rounding is about the float precision times the mean times the
    # spread, far below the mean squared, where raw power sums would lose the
    # spread of a billion plus a few altogether
    spread = float(max(abs(deviation) for deviation in deviations))
    scale = spread + 1e-6 * abs(float(mean))
    assert moments.mean == pytest.approx(float(mean), rel=1e-12, abs=1e-9 * scale)
    variance = sum(deviation**2 for deviation in deviations) / len(exact)
    # The profiler takes the third and fourth moments as lost where the
    # variance squared is below the smallest normal float, twice it here since
    # its own rounded variance may fall either side of the line. It marks them
    # with a zero fourth moment, beside which skew and kurtosis read neither,
    # so a combination's third moment from lost parts has no meaning to check
    lost = variance * variance < 2 * Fraction(sys.float_info.min)
    marked = lost and moments.m4 == 0.0
    measures = (moments.m2,) if marked else (moments.m2, moments.m3, moments.m4)
    for power, measured in enumerate(measures, start=2):
        true = float(sum(deviation**power for deviation in deviations))
        # A moment below the smallest normal float has lost its digits, and the
        # profiler takes it as zero
        tolerance = max(
            1e-9 * len(values) * scale**power, len(values) * sys.float_info.min
        )
        assert measured == pytest.approx(true, rel=1e-9, abs=tolerance)


def _priced(*, price: float | None) -> dict[str, object]:
    return {name: price if name == "price" else None for name in SCHEMA}


@settings(deadline=None)
@given(keys=KEYS)
# Found by hypothesis: a fourth moment of about 1e-311, too small for a normal float
@example(keys=[[_priced(price=price) for price in (None, 0.0, 2.985e-78)]])
# And a third moment of about 1e-293, a normal float, from a variance whose
# square is not, whole and combined from keys
@example(keys=[[_priced(price=price) for price in (0.0, 0.0, 3.4699808688163654e-98)]])
@example(
    keys=[
        [_priced(price=price) for price in (None, None, 0.0)],
        [_priced(price=price) for price in (None, 0.0, 0.0, 3.4699808688163654e-98)],
    ]
)
def test_an_asset_combined_from_its_keys_equals_its_whole_profile(
    keys: list[list[dict[str, object]]],
) -> None:
    rows = [row for key in keys for row in key]
    whole = _profile(rows=rows)

    combined = combine_profiles(profiles=[_profile(rows=key) for key in keys])

    assert _exact(profile=combined) == _exact(profile=whole)
    prices = [
        row["price"]
        for row in rows
        if isinstance(row["price"], float) and math.isfinite(row["price"])
    ]
    for profile in (whole, combined):
        price = profile.columns["price"]
        assert isinstance(price, NumberProfile)
        _assert_moments(moments=price.moments, values=prices)


def test_a_whole_asset_mean_equals_the_mean_combined_from_its_keys() -> None:
    keys = [[1e9 + 1, 1e9 + 2], [1e9 + 6], [1e9 + 3, 1e9 + 3, 1e9 + 9]]
    frames = [pl.LazyFrame({"price": key}) for key in keys]
    whole = profile_data(data=pl.concat(frames), identifiers=NO_IDENTIFIERS)

    combined = combine_profiles(
        profiles=[profile_data(data=f, identifiers=NO_IDENTIFIERS) for f in frames]
    )

    price, from_keys = whole.columns["price"], combined.columns["price"]
    assert isinstance(price, NumberProfile)
    assert isinstance(from_keys, NumberProfile)
    assert price.moments is not None
    assert from_keys.moments is not None
    assert from_keys.moments.mean == price.moments.mean == 1e9 + 4
    # Deviations from the mean are -3, -2, 2, -1, -1 and 5. Rounding is about
    # the float precision times the mean times the spread
    assert from_keys.moments.m2 == pytest.approx(44.0, rel=1e-8)
    assert price.moments.m2 == pytest.approx(44.0, rel=1e-8)


def test_identifiers_combine_to_their_exact_extremes() -> None:
    keys = [[BIG + 3, None], [BIG + 1], [BIG + 5, BIG + 3]]
    profiles = [
        profile_data(
            data=pl.LazyFrame({"uprn": key}, schema={"uprn": pl.Int64}),
            identifiers=frozenset({"uprn"}),
        )
        for key in keys
    ]

    uprn = combine_profiles(profiles=profiles).columns["uprn"]

    assert uprn == IdentifierProfile(
        count=4, null_count=1, minimum=BIG + 1, maximum=BIG + 5
    )


def test_nan_and_infinity_combine_by_adding_their_counts() -> None:
    profiles = [
        _profile(rows=[{"price": float("nan")}, {"price": None}]),
        _profile(rows=[{"price": float("inf")}, {"price": 1.0}]),
        _profile(rows=[{"price": -float("inf")}, {"price": float("nan")}]),
    ]

    price = combine_profiles(profiles=profiles).columns["price"]

    assert isinstance(price, NumberProfile)
    assert (price.count, price.null_count, price.non_finite_count) == (1, 1, 4)


def test_free_text_combined_has_no_distinct_count() -> None:
    profiles = [_profile(rows=[{"street": "a"}]), _profile(rows=[{"street": "a"}])]

    street = combine_profiles(profiles=profiles).columns["street"]

    assert isinstance(street, TextProfile)
    assert street.distinct_count is None


def test_one_profile_combines_to_itself() -> None:
    profile = _profile(rows=[{"price": 3.0, "street": "a", "tenure": "L"}])

    assert combine_profiles(profiles=[profile]) == profile


def test_no_profiles_are_refused() -> None:
    with pytest.raises(ProfileError) as raised:
        combine_profiles(profiles=[])

    assert "no profiles to combine" in str(raised.value)


def test_profiles_of_different_columns_are_refused() -> None:
    flags = Profile(
        row_count=1,
        columns={"sold": FlagProfile(count=1, null_count=0, true_count=1)},
    )

    with pytest.raises(ProfileError) as raised:
        combine_profiles(profiles=[_profile(rows=[]), flags])

    assert "different columns cannot combine" in str(raised.value)


def test_a_column_of_another_kind_is_refused() -> None:
    sold = profile_data(data=pl.LazyFrame({"sold": [True]}), identifiers=NO_IDENTIFIERS)
    dated = profile_data(
        data=pl.LazyFrame({"sold": [datetime(2024, 1, 1, tzinfo=UTC)]}),
        identifiers=NO_IDENTIFIERS,
    )

    with pytest.raises(ProfileError) as raised:
        combine_profiles(profiles=[sold, dated])

    assert "sold cannot combine a FlagProfile with a TimeProfile" in str(raised.value)


def test_keys_whose_moments_together_overflow_a_float_are_refused() -> None:
    keys = [
        profile_data(data=pl.LazyFrame({"rate": [value]}), identifiers=NO_IDENTIFIERS)
        for value in (1e160, -1e160)
    ]

    with pytest.raises(ProfileError) as raised:
        combine_profiles(profiles=keys)

    assert "rate has values too far apart for their moments" in str(raised.value)


def test_shapes_combine_to_the_extremes_of_their_sizes() -> None:
    keys = [
        Profile(
            row_count=3,
            columns={
                "outline": GeometryProfile(
                    count=2, null_count=1, smallest=21, largest=93
                )
            },
        ),
        Profile(
            row_count=1,
            columns={
                "outline": GeometryProfile(
                    count=0, null_count=1, smallest=None, largest=None
                )
            },
        ),
        Profile(
            row_count=2,
            columns={
                "outline": GeometryProfile(
                    count=2, null_count=0, smallest=13, largest=61
                )
            },
        ),
    ]

    combined = combine_profiles(profiles=keys)

    assert combined == Profile(
        row_count=6,
        columns={
            "outline": GeometryProfile(count=4, null_count=2, smallest=13, largest=93)
        },
    )

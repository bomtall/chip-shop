import math
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING

import polars as pl
import pytest
from polars.io.plugins import register_io_source

from fryer.validate.profile import (
    FlagProfile,
    GeometryProfile,
    IdentifierProfile,
    Moments,
    NumberProfile,
    ProfileError,
    TextProfile,
    TimeProfile,
)
from fryer.validate.profiler import profile_data
from fryer.validate.sketch import RELATIVE_ERROR, QuantileSketch

if TYPE_CHECKING:
    from collections.abc import Iterator

NO_IDENTIFIERS = frozenset[str]()
# Above 2 ** 53, where a float can no longer hold every whole number
BIG = 2**53

SALES = pl.DataFrame(
    {
        "parcel": [BIG + 3, BIG + 1, None, BIG + 5],
        "price": [100.0, 200.0, None, 300.0],
        "sold_on": [date(2024, 1, 31), None, date(2024, 3, 1), date(2024, 2, 1)],
        "street": ["High Street", "Mill Lane", None, "High Street"],
        "tenure": pl.Series(["F", "F", None, "F"], dtype=pl.Enum(["F", "L"])),
        "new_build": [True, False, False, None],
    }
)


def _refusal(*, data: pl.LazyFrame, identifiers: frozenset[str]) -> str:
    with pytest.raises(ProfileError) as raised:
        profile_data(data=data, identifiers=identifiers)
    return str(raised.value)


def test_every_column_is_profiled_by_its_kind() -> None:
    profile = profile_data(data=SALES.lazy(), identifiers=frozenset({"parcel"}))

    assert profile.row_count == SALES.height
    assert profile.columns == {
        "parcel": IdentifierProfile(
            count=3, null_count=1, minimum=BIG + 1, maximum=BIG + 5
        ),
        "price": NumberProfile(
            count=3,
            null_count=1,
            non_finite_count=0,
            minimum=100.0,
            maximum=300.0,
            moments=Moments(mean=200.0, m2=20_000.0, m3=0.0, m4=200_000_000.0),
            sketch=QuantileSketch(
                relative_error=RELATIVE_ERROR,
                positive={231: 1, 265: 1, 286: 1},
                negative={},
                zero_count=0,
            ),
        ),
        "sold_on": TimeProfile(
            count=3,
            null_count=1,
            earliest=datetime(2024, 1, 31, tzinfo=UTC),
            latest=datetime(2024, 3, 1, tzinfo=UTC),
        ),
        "street": TextProfile(
            count=3,
            null_count=1,
            distinct_count=2,
            shortest=9,
            longest=11,
            counts=None,
        ),
        "tenure": TextProfile(
            count=3,
            null_count=1,
            distinct_count=1,
            shortest=1,
            longest=1,
            counts={"F": 3, "L": 0},
        ),
        "new_build": FlagProfile(count=3, null_count=1, true_count=1),
    }


def test_whole_numbers_get_the_moments_of_their_values() -> None:
    data = pl.LazyFrame({"rooms": [1, 2, 3, 2]}, schema={"rooms": pl.UInt8})

    rooms = profile_data(data=data, identifiers=NO_IDENTIFIERS).columns["rooms"]

    assert isinstance(rooms, NumberProfile)
    assert rooms.moments is not None
    assert (rooms.minimum, rooms.maximum, rooms.moments.mean) == (1.0, 3.0, 2.0)
    assert rooms.moments.m2 == pytest.approx(2.0)
    assert rooms.moments.m3 == pytest.approx(0.0)
    assert rooms.moments.m4 == pytest.approx(2.0)


def test_skewed_values_keep_their_third_and_fourth_moments() -> None:
    data = pl.LazyFrame({"price": [1.0, 1.0, 1.0, 5.0]})

    price = profile_data(data=data, identifiers=NO_IDENTIFIERS).columns["price"]

    # Deviations from the mean of 2 are -1, -1, -1 and 3
    assert isinstance(price, NumberProfile)
    assert price.moments is not None
    assert price.moments.m2 == pytest.approx(12.0)
    assert price.moments.m3 == pytest.approx(24.0)
    assert price.moments.m4 == pytest.approx(84.0)


def test_nan_and_infinity_are_counted_apart_from_nulls_and_statistics() -> None:
    data = pl.LazyFrame(
        {"rate": [float("nan"), 2.0, None, float("inf"), -float("inf"), 4.0]}
    )

    rate = profile_data(data=data, identifiers=NO_IDENTIFIERS).columns["rate"]

    assert rate == NumberProfile(
        count=2,
        null_count=1,
        non_finite_count=3,
        minimum=2.0,
        maximum=4.0,
        moments=Moments(mean=3.0, m2=2.0, m3=0.0, m4=2.0),
        sketch=QuantileSketch(
            relative_error=RELATIVE_ERROR,
            positive={35: 1, 70: 1},
            negative={},
            zero_count=0,
        ),
    )


def test_identifiers_keep_their_exact_extremes() -> None:
    data = pl.LazyFrame(
        {"uprn": [2**64 - 1, BIG + 1, BIG + 2]}, schema={"uprn": pl.UInt64}
    )

    uprn = profile_data(data=data, identifiers=frozenset({"uprn"})).columns["uprn"]

    assert uprn == IdentifierProfile(
        count=3, null_count=0, minimum=BIG + 1, maximum=2**64 - 1
    )


def test_an_integer_column_not_named_an_identifier_is_a_number() -> None:
    data = pl.LazyFrame({"rooms": [BIG + 1]})

    rooms = profile_data(data=data, identifiers=NO_IDENTIFIERS).columns["rooms"]

    assert isinstance(rooms, NumberProfile)
    assert rooms.maximum == float(BIG)


def test_an_identifier_that_is_not_a_column_is_refused() -> None:
    data = pl.LazyFrame({"uprn": [1]})

    refusal = _refusal(data=data, identifiers=frozenset({"uprn", "toid", "parcel"}))

    assert "identifiers parcel, toid are not columns" in refusal


@pytest.mark.parametrize(
    "dtype",
    [
        pytest.param(pl.Float64, id="float"),
        pytest.param(pl.String, id="text"),
        pytest.param(pl.Boolean, id="flag"),
    ],
)
def test_an_identifier_that_is_not_an_integer_column_is_refused(
    dtype: pl.DataType,
) -> None:
    data = pl.LazyFrame(
        {"uprn": [None], "toid": [1], "parcel": [None], "town": [None]},
        schema={"uprn": dtype, "toid": pl.Int64, "parcel": dtype, "town": dtype},
    )

    refusal = _refusal(
        data=data, identifiers=frozenset({"uprn", "toid", "parcel", "town"})
    )

    assert "identifiers parcel, town, uprn are not integer columns" in refusal


def test_a_constant_column_has_no_spread() -> None:
    data = pl.LazyFrame({"price": [7.5, 7.5, 7.5]})

    price = profile_data(data=data, identifiers=NO_IDENTIFIERS).columns["price"]

    assert isinstance(price, NumberProfile)
    assert price.moments == Moments(mean=7.5, m2=0.0, m3=0.0, m4=0.0)


def test_moments_too_small_for_a_float_are_zero() -> None:
    data = pl.LazyFrame({"rate": [0.0, 1e-132]})

    rate = profile_data(data=data, identifiers=NO_IDENTIFIERS).columns["rate"]

    assert isinstance(rate, NumberProfile)
    assert rate.moments == Moments(mean=5e-133, m2=5e-265, m3=0.0, m4=0.0)


def test_moments_lost_to_rounding_beside_large_values_are_zero() -> None:
    # The example hypothesis found: one float apart near a billion, where
    # polars's skew and kurtosis are NaN
    data = pl.LazyFrame({"price": [1e9, math.nextafter(1e9, math.inf)]})

    price = profile_data(data=data, identifiers=NO_IDENTIFIERS).columns["price"]

    assert isinstance(price, NumberProfile)
    assert price.moments is not None
    assert price.moments.m2 == pytest.approx(2**-47)
    assert (price.moments.m3, price.moments.m4) == (0.0, 0.0)


@pytest.mark.parametrize(
    "values",
    [
        pytest.param([1e200, 1.0], id="variance overflows"),
        pytest.param(
            [0.0] * 1000 + [1e78], id="fourth moment overflows, its power does not"
        ),
        pytest.param([1e125, -1e125], id="third power of the deviation overflows"),
        pytest.param([1e100, -1e100], id="fourth power of the deviation overflows"),
    ],
)
def test_moments_too_large_for_a_float_are_refused(values: list[float]) -> None:
    data = pl.LazyFrame({"rate": values})

    assert "rate has values too far apart for their moments" in _refusal(
        data=data, identifiers=NO_IDENTIFIERS
    )


def test_an_empty_column_has_no_extremes_or_moments() -> None:
    data = pl.LazyFrame(
        {"price": [None, None], "street": [None, None], "sold_at": [None, None]},
        schema={
            "price": pl.Float64,
            "street": pl.String,
            "sold_at": pl.Datetime("us", "UTC"),
        },
    )

    profile = profile_data(data=data, identifiers=NO_IDENTIFIERS)

    assert profile.columns["price"] == NumberProfile(
        count=0,
        null_count=2,
        non_finite_count=0,
        minimum=None,
        maximum=None,
        moments=None,
        sketch=QuantileSketch(
            relative_error=RELATIVE_ERROR, positive={}, negative={}, zero_count=0
        ),
    )
    assert profile.columns["street"] == TextProfile(
        count=0,
        null_count=2,
        distinct_count=0,
        shortest=None,
        longest=None,
        counts=None,
    )
    assert profile.columns["sold_at"] == TimeProfile(
        count=0, null_count=2, earliest=None, latest=None
    )


def test_a_time_in_another_zone_is_taken_to_utc() -> None:
    london = pl.Series([datetime(2024, 7, 1, 9, tzinfo=UTC)]).dt.convert_time_zone(
        "Europe/London"
    )

    profile = profile_data(
        data=pl.LazyFrame({"sold_at": london}), identifiers=NO_IDENTIFIERS
    )

    assert profile.columns["sold_at"] == TimeProfile(
        count=1,
        null_count=0,
        earliest=datetime(2024, 7, 1, 9, tzinfo=UTC),
        latest=datetime(2024, 7, 1, 9, tzinfo=UTC),
    )


def test_a_categorical_column_is_free_text() -> None:
    data = pl.LazyFrame({"town": pl.Series(["A", "B", "A"], dtype=pl.Categorical)})

    town = profile_data(data=data, identifiers=NO_IDENTIFIERS).columns["town"]

    assert town == TextProfile(
        count=3, null_count=0, distinct_count=2, shortest=1, longest=1, counts=None
    )


def test_an_enum_column_may_be_called_count() -> None:
    data = pl.LazyFrame({"count": pl.Series(["F", "F"], dtype=pl.Enum(["F", "L"]))})

    count = profile_data(data=data, identifiers=NO_IDENTIFIERS).columns["count"]

    assert isinstance(count, TextProfile)
    assert count.counts == {"F": 2, "L": 0}


def test_the_data_is_read_once() -> None:
    reads: list[list[str] | None] = []

    def source(
        with_columns: list[str] | None,
        predicate: pl.Expr | None,  # noqa: ARG001
        n_rows: int | None,  # noqa: ARG001
        batch_size: int | None,  # noqa: ARG001
    ) -> Iterator[pl.DataFrame]:
        reads.append(with_columns)
        yield SALES if with_columns is None else SALES.select(with_columns)

    profile_data(
        data=register_io_source(io_source=source, schema=SALES.schema),
        identifiers=frozenset({"parcel"}),
    )

    assert len(reads) == 1


def test_times_without_a_zone_are_refused() -> None:
    data = pl.LazyFrame({"sold_at": [datetime(2024, 1, 1)]})  # noqa: DTZ001

    assert "sold_at holds times without a zone" in _refusal(
        data=data, identifiers=NO_IDENTIFIERS
    )


def test_a_column_with_no_statistics_is_refused() -> None:
    data = pl.LazyFrame({"tags": [["a", "b"]]})

    assert "tags is List(String), which a profile has no" in _refusal(
        data=data, identifiers=NO_IDENTIFIERS
    )


def test_a_frame_with_no_columns_is_refused() -> None:
    assert "no columns has nothing to profile" in _refusal(
        data=pl.LazyFrame(), identifiers=NO_IDENTIFIERS
    )


def test_a_shape_is_profiled_by_the_sizes_of_its_wkb() -> None:
    point = bytes.fromhex("0101000000" + "00" * 16)
    square = bytes.fromhex("0103000000" + "01000000" + "05000000" + "00" * 80)
    data = pl.LazyFrame(
        {"outline": [point, square, None], "none": [None, None, None]},
        schema={"outline": pl.Binary, "none": pl.Binary},
    )

    profile = profile_data(data=data, identifiers=NO_IDENTIFIERS)

    assert profile.columns == {
        "outline": GeometryProfile(
            count=2, null_count=1, smallest=len(point), largest=len(square)
        ),
        "none": GeometryProfile(count=0, null_count=3, smallest=None, largest=None),
    }

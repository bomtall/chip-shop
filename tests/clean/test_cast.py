from datetime import UTC, date, datetime, timedelta, timezone
from typing import TYPE_CHECKING

import polars as pl
import pytest
from hypothesis import given
from hypothesis import strategies as st

from fryer.clean.cast import ISO_DATE, ISO_DATETIME, cast_text
from fryer.clean.error import CleanError
from fryer.core.declaration import DType

if TYPE_CHECKING:
    from collections.abc import Callable

ISO = {DType.DATE: ISO_DATE, DType.DATETIME: ISO_DATETIME}
# Naive, as a source writes a time without an offset
EARLIEST = datetime(1000, 1, 1)  # noqa: DTZ001 - the bound of naive datetimes
# A day in from each end, so the time stays in range when moved to UTC
FIRST_IN_ANY_OFFSET = datetime(1000, 1, 2)  # noqa: DTZ001 - the bound of naive datetimes
LAST_IN_ANY_OFFSET = datetime(9999, 12, 30)  # noqa: DTZ001 - the bound of naive datetimes
# Every offset polars reads, which is under a day, in whole minutes
OFFSETS = st.integers(min_value=-(24 * 60 - 1), max_value=24 * 60 - 1).map(
    lambda minutes: timezone(timedelta(minutes=minutes))
)
WITH_COLON = "%Y-%m-%dT%H:%M:%S%:z"


def _cast(*, text: list[str | None], dtype: DType, time_format: str | None) -> list:
    frame = pl.LazyFrame({"value": text}, schema={"value": pl.String})
    return (
        frame.select(cast_text(column="value", dtype=dtype, time_format=time_format))
        .collect()["value"]
        .to_list()
    )


def _written[T](
    *, values: list[T | None], write: Callable[[T], str]
) -> list[str | None]:
    return [None if value is None else write(value) for value in values]


# Python's white space includes all of polars', so text Python finds unpadded
# polars does too
UNPADDED = st.text().filter(lambda value: value == value.strip())
PADDING = st.text(alphabet=" \t\u00a0", max_size=3)


@given(values=st.lists(st.none() | UNPADDED))
def test_text_stays_as_it_is(values: list[str | None]) -> None:
    assert _cast(text=values, dtype=DType.STR, time_format=None) == values


@given(value=UNPADDED, before=PADDING, after=PADDING)
def test_text_loses_the_white_space_around_it(
    value: str, before: str, after: str
) -> None:
    padded = f"{before}{value}{after}"

    assert _cast(text=[padded], dtype=DType.STR, time_format=None) == [value]


@given(
    values=st.lists(st.none() | st.integers(min_value=-(2**63), max_value=2**63 - 1))
)
def test_an_integer_reads_back_from_its_text(values: list[int | None]) -> None:
    text = _written(values=values, write=str)

    assert _cast(text=text, dtype=DType.I64, time_format=None) == values


@given(values=st.lists(st.none() | st.floats(allow_nan=False)))
def test_a_float_reads_back_from_its_shortest_text(values: list[float | None]) -> None:
    text = _written(values=values, write=repr)

    assert _cast(text=text, dtype=DType.F64, time_format=None) == values


@given(values=st.lists(st.none() | st.booleans()))
def test_a_flag_reads_back_from_true_or_false(values: list[bool | None]) -> None:
    text = _written(values=values, write=lambda flag: str(flag).lower())

    assert _cast(text=text, dtype=DType.BOOL, time_format=None) == values


@pytest.mark.parametrize("time_format", [None, "%d/%m/%Y", "%Y-%m-%d %H:%M"])
@given(values=st.lists(st.none() | st.dates(min_value=date(1000, 1, 1))))
def test_a_date_reads_back_as_its_format_writes_it(
    time_format: str | None, values: list[date | None]
) -> None:
    write = "%Y-%m-%d" if time_format is None else time_format
    text = _written(values=values, write=lambda day: day.strftime(write))

    assert _cast(text=text, dtype=DType.DATE, time_format=time_format) == values


@pytest.mark.parametrize(
    ("time_format", "write"),
    [
        (None, "%Y-%m-%dT%H:%M:%S"),
        ("%Y-%m-%dT%H:%M:%S%.6f", "%Y-%m-%dT%H:%M:%S.%f"),
        ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%SZ"),
        ("%d/%m/%Y %H:%M:%S %z", "%d/%m/%Y %H:%M:%S +0000"),
    ],
)
@given(values=st.lists(st.none() | st.datetimes(min_value=EARLIEST)))
def test_a_datetime_reads_back_in_utc_as_its_format_writes_it(
    time_format: str | None, write: str, values: list[datetime | None]
) -> None:
    # Python writes polars' %.6f as .%f, and an offset of zero for a naive time
    # only as a literal. A format without fractions keeps whole seconds
    text = _written(values=values, write=lambda time: time.strftime(write))
    if "%f" not in write:
        values = [
            None if value is None else value.replace(microsecond=0) for value in values
        ]

    assert _cast(text=text, dtype=DType.DATETIME, time_format=time_format) == [
        None if value is None else value.replace(tzinfo=UTC) for value in values
    ]


@pytest.mark.parametrize(
    ("time_format", "write"),
    [
        (WITH_COLON, WITH_COLON),
        ("%d/%m/%Y %H:%M:%S %z", "%d/%m/%Y %H:%M:%S %z"),
        ("%Y-%m-%dT%H:%M:%S%.6f%:z", "%Y-%m-%dT%H:%M:%S.%f%:z"),
    ],
)
@given(
    values=st.lists(
        st.none()
        | st.datetimes(
            min_value=FIRST_IN_ANY_OFFSET,
            max_value=LAST_IN_ANY_OFFSET,
            timezones=OFFSETS,
        )
    )
)
def test_a_datetime_with_an_offset_reads_back_as_the_same_instant_in_utc(
    time_format: str, write: str, values: list[datetime | None]
) -> None:
    text = _written(values=values, write=lambda time: time.strftime(write))
    if "%f" not in write:
        values = [
            None if value is None else value.replace(microsecond=0) for value in values
        ]

    assert _cast(text=text, dtype=DType.DATETIME, time_format=time_format) == [
        None if value is None else value.astimezone(UTC) for value in values
    ]


@pytest.mark.parametrize(
    ("text", "instant"),
    [
        ("2024-03-10T00:30:00+01:00", datetime(2024, 3, 9, 23, 30, tzinfo=UTC)),
        ("2024-03-09T21:15:00-05:00", datetime(2024, 3, 10, 2, 15, tzinfo=UTC)),
        # Noon in London in winter and in summer, an hour apart in UTC
        ("2024-01-15T12:00:00+00:00", datetime(2024, 1, 15, 12, tzinfo=UTC)),
        ("2024-07-15T12:00:00+01:00", datetime(2024, 7, 15, 11, tzinfo=UTC)),
    ],
)
def test_a_datetime_with_an_offset_is_converted_to_utc(
    text: str, instant: datetime
) -> None:
    assert _cast(text=[text], dtype=DType.DATETIME, time_format=WITH_COLON) == [instant]


@pytest.mark.parametrize(
    ("text", "dtype", "time_format"),
    [
        (" 2024-01-15", DType.DATE, None),
        ("+2024-01-15", DType.DATE, None),
        ("2024-1-5", DType.DATE, None),
        ("15/ 1/2024", DType.DATE, "%d/%m/%Y"),
        ("2024-01-15 23:59", DType.DATE, "%Y-%m-%d %H:%M"),
        (" 2024-01-15T10:30:00", DType.DATETIME, None),
        ("2024-01-15T 10:30:00", DType.DATETIME, None),
        ("2024-01-15T10:30:00.123456789", DType.DATETIME, "%Y-%m-%dT%H:%M:%S%.f"),
        ("2024-01-15T10:30:00", DType.DATETIME, "%Y-%m-%dT%H:%M:%S%.6f"),
        # An offset in a form its format does not describe
        ("2024-01-15T10:30:00+0100", DType.DATETIME, WITH_COLON),
        ("2024-01-15T10:30:00+01:00", DType.DATETIME, "%Y-%m-%dT%H:%M:%S%z"),
        # Lenient in the same ways with an offset as without one
        (" 2024-01-15T10:30:00+01:00", DType.DATETIME, WITH_COLON),
        ("2024-1-15T10:30:00+01:00", DType.DATETIME, WITH_COLON),
        ("2024-01-15T 10:30:00-05:00", DType.DATETIME, WITH_COLON),
        ("2024-01-15T10:30:00-00:00", DType.DATETIME, WITH_COLON),
        ("15/01/2024 10:30  +0100", DType.DATETIME, "%d/%m/%Y %H:%M %z"),
        ("2024-01-15T10:30:00+01:00", DType.DATETIME, "%Y-%m-%dT%H:%M:%S%.6f%:z"),
    ],
)
def test_a_time_polars_would_read_leniently_fails_the_build(
    text: str, dtype: DType, time_format: str | None
) -> None:
    written_as = ISO[dtype] if time_format is None else time_format

    with pytest.raises(pl.exceptions.PolarsError) as raised:
        _cast(text=[text], dtype=dtype, time_format=time_format)

    assert f"value: {text} is not written as {written_as}" in str(raised.value)


@pytest.mark.parametrize("text", ["1e400", "-1e400"])
def test_a_float_too_big_to_hold_fails_the_build(text: str) -> None:
    with pytest.raises(pl.exceptions.PolarsError) as raised:
        _cast(text=["inf", text], dtype=DType.F64, time_format=None)

    assert f"value: {text} is too big for a float" in str(raised.value)


@pytest.mark.parametrize("text", ["1e-400", "-1E-999", "0.5e-330"])
def test_a_float_too_small_to_hold_fails_the_build(text: str) -> None:
    with pytest.raises(pl.exceptions.PolarsError) as raised:
        _cast(text=["0", text], dtype=DType.F64, time_format=None)

    assert f"value: {text} is too small for a float" in str(raised.value)


@pytest.mark.parametrize("text", ["0", "-0.0", "0e-400", "0.000E5"])
def test_a_zero_written_any_way_reads_as_zero(text: str) -> None:
    assert _cast(text=[text], dtype=DType.F64, time_format=None) == [0.0]


@pytest.mark.parametrize(
    ("text", "dtype", "time_format"),
    [
        ("twelve", DType.I64, None),
        ("1.5", DType.I64, None),
        (" 12", DType.I64, None),
        ("9223372036854775808", DType.I64, None),
        ("1,000.5", DType.F64, None),
        ("yes", DType.BOOL, None),
        ("True", DType.BOOL, None),
        ("15/01/2024", DType.DATE, None),
        ("2024-01-15 00:00", DType.DATE, None),
        ("2024-02-30", DType.DATE, None),
        ("2024-01-15", DType.DATE, "%d/%m/%Y"),
        ("2024-01-15 10:30", DType.DATETIME, None),
        ("2024-01-15T10:30:00.500", DType.DATETIME, None),
        ("2024-01-15T10:30:00Z", DType.DATETIME, None),
        ("2024-01-15T10:30:00+01:00", DType.DATETIME, None),
        ("2024-01-15T10:30:00.123456789", DType.DATETIME, "%Y-%m-%dT%H:%M:%S%.6f"),
        ("2024-01-15T10:30:00+1:00", DType.DATETIME, WITH_COLON),
        ("2024-01-15T10:30:00+01:00", DType.DATETIME, "%Y-%m-%dT%H:%M:%S"),
        (
            "2024-01-15T10:30:00.123456789+01:00",
            DType.DATETIME,
            "%Y-%m-%dT%H:%M:%S%.6f%:z",
        ),
    ],
)
def test_text_that_does_not_read_as_its_dtype_fails_the_build(
    text: str, dtype: DType, time_format: str | None
) -> None:
    with pytest.raises(pl.exceptions.PolarsError):
        _cast(text=[text], dtype=dtype, time_format=time_format)


@pytest.mark.parametrize("dtype", [DType.STR, DType.I64, DType.F64, DType.BOOL])
def test_a_time_format_is_only_for_times(dtype: DType) -> None:
    with pytest.raises(CleanError) as raised:
        cast_text(column="sold", dtype=dtype, time_format="%Y")

    assert f"sold: a time format is for a date or datetime, not {dtype}" in str(
        raised.value
    )


@pytest.mark.parametrize("code", ["%::z", "%:::z", "%#z"])
def test_an_offset_polars_cannot_write_back_is_refused(code: str) -> None:
    with pytest.raises(CleanError) as raised:
        cast_text(
            column="sold", dtype=DType.DATETIME, time_format=f"%Y-%m-%dT%H:%M:%S{code}"
        )

    assert f"sold: an offset is written as %z or %:z, not {code}" in str(raised.value)


@pytest.mark.parametrize(
    ("text", "time_format"),
    [
        ("2024-01-15 10:30:00+0100 Mon", "%Y-%m-%d %H:%M:%S%z %a"),
        ("2024-01-15 10:30:00+0100\tMon", "%Y-%m-%d %H:%M:%S%z\t%a"),
    ],
)
def test_an_offset_may_be_followed_by_white_space(text: str, time_format: str) -> None:
    assert _cast(text=[text], dtype=DType.DATETIME, time_format=time_format) == [
        datetime(2024, 1, 15, 9, 30, tzinfo=UTC)
    ]


@pytest.mark.parametrize("time_format", ["%+", "%Y %+", "%:+"])
def test_iso_8601_with_its_offset_inside_one_code_is_refused(time_format: str) -> None:
    with pytest.raises(CleanError) as raised:
        cast_text(column="sold", dtype=DType.DATETIME, time_format=time_format)

    assert "sold: %+ has an offset, so write it out, with %z or %:z" in str(
        raised.value
    )


@pytest.mark.parametrize(
    "time_format", ["%Y-%m-%d %H:%M:%S %z %Z", "%Z %d/%m/%Y %H:%M %:z"]
)
def test_an_offset_with_a_zone_name_is_refused(time_format: str) -> None:
    with pytest.raises(CleanError) as raised:
        cast_text(column="sold", dtype=DType.DATETIME, time_format=time_format)

    assert "sold: a time with an offset cannot also have a zone name, %Z" in str(
        raised.value
    )


def test_a_zone_name_without_an_offset_reads_as_utc() -> None:
    assert _cast(
        text=["2024-01-15 10:30:00 UTC"],
        dtype=DType.DATETIME,
        time_format="%Y-%m-%d %H:%M:%S %Z",
    ) == [datetime(2024, 1, 15, 10, 30, tzinfo=UTC)]


@pytest.mark.parametrize("after", ["Z", "]", "%H"])
def test_an_offset_joined_to_what_follows_is_refused(after: str) -> None:
    with pytest.raises(CleanError) as raised:
        cast_text(
            column="sold", dtype=DType.DATETIME, time_format=f"%Y-%m-%d %:z{after}"
        )

    assert "sold: an offset must end the time or be followed by white space" in str(
        raised.value
    )


def test_a_shape_is_not_cast_from_text() -> None:
    with pytest.raises(CleanError) as raised:
        cast_text(column="outline", dtype=DType.GEOMETRY, time_format=None)

    assert "outline: a shape is read as WKB from a feature, not from text" in str(
        raised.value
    )

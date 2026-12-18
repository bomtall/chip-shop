from datetime import UTC, date, datetime
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

import polars as pl
import pytest
from hypothesis import given
from hypothesis import strategies as st

from fryer.store.content_hash import ContentHashError, parquet_hash

if TYPE_CHECKING:
    from pathlib import Path

# Every column type a table may hold, and the values most likely to be written
# differently by another DuckDB: nulls, separators, a backslash, non-ASCII text,
# negative zero, NaN, infinity and the extremes of a double
ROWS = {
    "id": [1, 2, 3, 4],
    "name": ["plain", "tab\tnew\nline\rcr", "back\\slash \\N", None],
    "label": ["Café", "", "日本", None],
    "price": [0.1, -0.0, float("nan"), None],
    "size": [float("inf"), 5e-324, 1.7976931348623157e308, -1e-300],
    "flag": [True, False, None, True],
    "day": [date(1995, 1, 1), date(2024, 2, 29), None, date(9999, 12, 31)],
    "at": [
        datetime(2024, 7, 1, 12, 0, tzinfo=UTC),
        datetime(2000, 1, 1, 0, 0, 0, 1, tzinfo=UTC),
        None,
        datetime(1970, 1, 1, tzinfo=UTC),
    ],
    "local": [datetime(2024, 1, 2, 3, 4, 5), None, None, None],  # noqa: DTZ001 - a naive column is a type a table may hold
}
# The significant digits each float column of ROWS is hashed to
DIGITS = {"price": 6, "size": 17}
# The hash of ROWS. It changes only if the method or DuckDB's way of writing a
# value changes, and either changes every content hash, so it is a declaration
GOLDEN = "bce55c772cc3a8d22e7388c434dfb7ddb3055bee8021d1238f8a2db0eb45ae56"


def _hash(*, directory: Path, frame: pl.DataFrame, digits: dict[str, int]) -> str:
    directory.mkdir(exist_ok=True)
    path = directory / "table.parquet"
    frame.write_parquet(path)
    return parquet_hash(path=path, digits=digits)


def _refusal(*, directory: Path, frame: pl.DataFrame, digits: dict[str, int]) -> str:
    with pytest.raises(ContentHashError) as raised:
        _hash(directory=directory, frame=frame, digits=digits)
    return str(raised.value)


def _changed(*, column: str, row: int, value: object) -> pl.DataFrame:
    values: list[object] = list(ROWS[column])
    values[row] = value
    dtype = pl.DataFrame(ROWS)[column].dtype
    return pl.DataFrame({**ROWS, column: pl.Series(column, values, dtype=dtype)})


def test_the_hash_of_a_table_is_its_golden(tmp_path: Path) -> None:
    assert _hash(directory=tmp_path, frame=pl.DataFrame(ROWS), digits=DIGITS) == GOLDEN


@given(order=st.permutations(range(len(ROWS["id"]))))
def test_the_order_of_rows_does_not_count(
    tmp_path_factory: pytest.TempPathFactory, order: list[int]
) -> None:
    frame = pl.DataFrame(ROWS)[order]

    directory = tmp_path_factory.mktemp("rows")
    assert _hash(directory=directory, frame=frame, digits=DIGITS) == GOLDEN


@pytest.mark.parametrize(
    ("column", "row", "value"),
    [
        ("id", 0, 5),
        ("name", 3, "\\N"),
        ("name", 0, "plain "),
        ("label", 1, None),
        ("price", 0, 0.100001),
        ("size", 3, -1.0000000000000001e-300 * 1.5),
        ("flag", 2, False),
        ("day", 1, date(2024, 2, 28)),
        ("at", 1, datetime(2000, 1, 1, tzinfo=UTC)),
    ],
    ids=[
        "an integer",
        "a null and the text \\N",
        "a trailing space",
        "an empty text and a null",
        "a float within its digits",
        "a float at seventeen digits",
        "a null and false",
        "a day",
        "a microsecond",
    ],
)
def test_a_changed_value_changes_the_hash(
    tmp_path: Path, column: str, row: int, value: object
) -> None:
    frame = _changed(column=column, row=row, value=value)

    assert _hash(directory=tmp_path, frame=frame, digits=DIGITS) != GOLDEN


@pytest.mark.parametrize(
    ("row", "value"),
    [(0, 0.1 + 1e-17), (0, 0.1000004), (1, 0.0), (2, -float("nan"))],
    ids=[
        "the last bits of a float",
        "a float past its digits",
        "positive and negative zero",
        "a NaN and a negative NaN",
    ],
)
def test_what_is_beyond_a_floats_digits_does_not_count(
    tmp_path: Path, row: int, value: float
) -> None:
    frame = _changed(column="price", row=row, value=value)

    assert _hash(directory=tmp_path, frame=frame, digits=DIGITS) == GOLDEN


def test_the_digits_a_float_is_hashed_to_count(tmp_path: Path) -> None:
    digits = {**DIGITS, "price": 7}

    assert _hash(directory=tmp_path, frame=pl.DataFrame(ROWS), digits=digits) != GOLDEN


def test_a_separator_inside_a_value_is_not_a_column_boundary(tmp_path: Path) -> None:
    joined = pl.DataFrame({"a": ["x\ty"], "b": ["z"]})
    split = pl.DataFrame({"a": ["x"], "b": ["y\tz"]})

    assert _hash(directory=tmp_path / "joined", frame=joined, digits={}) != _hash(
        directory=tmp_path / "split", frame=split, digits={}
    )


@pytest.mark.parametrize(
    ("first", "second"),
    [
        (
            pl.DataFrame({"a:i64\tb": ["1"], "c": ["x"]}),
            pl.DataFrame({"a": [1], "b:str\tc": ["x"]}),
        ),
        (
            pl.DataFrame({"a": [True], "b:str\tc": ["x"]}),
            pl.DataFrame({"a:bool\tb": ["true"], "c": ["x"]}),
        ),
    ],
    ids=["a name holding a separator", "a name holding a kind"],
)
def test_no_column_name_can_pass_for_another(
    tmp_path: Path, first: pl.DataFrame, second: pl.DataFrame
) -> None:
    assert _hash(directory=tmp_path / "first", frame=first, digits={}) != _hash(
        directory=tmp_path / "second", frame=second, digits={}
    )


def test_a_repeated_row_counts_twice(tmp_path: Path) -> None:
    frame = pl.DataFrame(ROWS)

    doubled = pl.concat([frame, frame.head(1)])

    assert _hash(directory=tmp_path, frame=doubled, digits=DIGITS) != GOLDEN


@pytest.mark.parametrize(
    "frame",
    [
        pl.DataFrame(ROWS).rename({"label": "title"}),
        pl.DataFrame(ROWS).with_columns(pl.col("id").cast(pl.String)),
        pl.DataFrame(ROWS).select(reversed(list(ROWS))),
    ],
    ids=["a column's name", "a column's type", "the order of columns"],
)
def test_the_shape_of_a_table_counts(tmp_path: Path, frame: pl.DataFrame) -> None:
    assert _hash(directory=tmp_path, frame=frame, digits=DIGITS) != GOLDEN


@pytest.mark.parametrize(
    "dtype",
    [pl.Categorical(), pl.Enum(["a", "b"])],
    ids=["categorical", "enum"],
)
def test_text_with_a_set_of_values_hashes_as_text(
    tmp_path: Path, dtype: pl.DataType
) -> None:
    text = pl.DataFrame({"a": ["a", "b"]})

    assert _hash(
        directory=tmp_path / "set", frame=text.cast({"a": dtype}), digits={}
    ) == _hash(directory=tmp_path / "text", frame=text, digits={})


def test_a_time_in_another_zone_is_hashed_as_its_utc_instant(tmp_path: Path) -> None:
    instant = datetime(2024, 7, 1, 12, 0, tzinfo=UTC)
    utc = pl.DataFrame({"at": [instant]})
    london = pl.DataFrame({"at": [instant.astimezone(ZoneInfo("Europe/London"))]})

    assert _hash(directory=tmp_path / "utc", frame=utc, digits={}) == _hash(
        directory=tmp_path / "london", frame=london, digits={}
    )


@pytest.mark.parametrize(
    ("frame", "digits", "expected"),
    [
        (pl.DataFrame({"tags": [["a"]]}), {}, "tags is List(String)"),
        (pl.DataFrame({"n": pl.Series([1], dtype=pl.Int32)}), {}, "n is Int32"),
        (
            pl.DataFrame({"d": pl.Series([86_400_000_000], dtype=pl.Duration("us"))}),
            {},
            "d is Duration(time_unit='us')",
        ),
        (
            pl.DataFrame({"t": [datetime(2024, 1, 1, tzinfo=UTC)]}).cast(
                {"t": pl.Datetime("ms", "UTC")}
            ),
            {},
            "t is Datetime(time_unit='ms', time_zone='UTC')",
        ),
        (
            pl.DataFrame({"A": [1], "a": [2]}),
            {},
            "A differs from another column only by case",
        ),
        (pl.DataFrame({"x": [1.5]}), {}, "x is a float, so it needs its digits"),
        (
            pl.DataFrame({"n": [1]}),
            {"n": 3},
            "digits are given for n, which is not a float",
        ),
        (pl.DataFrame(), {}, "it has no columns"),
    ],
    ids=[
        "a nested column",
        "a narrow integer",
        "a duration",
        "milliseconds",
        "names that differ by case",
        "a float without digits",
        "digits for an integer",
        "no columns",
    ],
)
def test_what_cannot_be_hashed_safely_is_refused(
    tmp_path: Path, frame: pl.DataFrame, digits: dict[str, int], expected: str
) -> None:
    assert expected in _refusal(directory=tmp_path, frame=frame, digits=digits)


def test_a_path_that_reads_as_a_pattern_is_refused(tmp_path: Path) -> None:
    directory = tmp_path / "sales*"

    problems = _refusal(directory=directory, frame=pl.DataFrame({"n": [1]}), digits={})

    assert "its name holds one of *?[{" in problems

from dataclasses import replace

import polars as pl
import pytest
from pydantic import ValidationError

from fryer.core.declaration import DType
from fryer.validate.registry import load_validator
from fryer.validate.structure import ColumnsMatch, ColumnType, NotNull
from fryer.validate.validator import Check, ValidatorName
from tests.validate.subjects import SALES, subject_of, with_nulls

COLUMNS = ColumnsMatch(columns=tuple(SALES.columns))
DTYPES = {
    "sale_id": DType.I64,
    "price": DType.F64,
    "sold_on": DType.DATE,
    "street": DType.STR,
    "new_build": DType.BOOL,
    "recorded_at": DType.DATETIME,
}


def test_the_declared_columns_pass() -> None:
    check = COLUMNS.check(subject=subject_of(data=SALES))

    assert check == Check(
        validator=ValidatorName.COLUMNS_MATCH,
        column_name=None,
        passed=True,
        measured="sale_id, price, sold_on, street, new_build, recorded_at",
        expected="the columns sale_id, price, sold_on, street, new_build, recorded_at",
    )


def test_the_columns_in_another_order_pass() -> None:
    reordered = SALES.select(reversed(SALES.columns))

    assert COLUMNS.check(subject=subject_of(data=reordered)).passed


def test_a_missing_column_fails() -> None:
    check = COLUMNS.check(subject=subject_of(data=SALES.drop("street")))

    assert not check.passed
    assert check.measured == "sale_id, price, sold_on, new_build, recorded_at"


def test_an_unexpected_column_fails() -> None:
    added = SALES.with_columns(pl.lit("x").alias("postcode"))

    check = COLUMNS.check(subject=subject_of(data=added))

    assert not check.passed
    assert check.measured is not None
    assert check.measured.endswith(", postcode")


def test_a_renamed_column_fails() -> None:
    renamed = SALES.rename({"street": "road"})

    assert not COLUMNS.check(subject=subject_of(data=renamed)).passed


@pytest.mark.parametrize(("column", "dtype"), DTYPES.items())
def test_each_declared_dtype_passes(column: str, dtype: DType) -> None:
    check = ColumnType(column=column, dtype=dtype).check(subject=subject_of(data=SALES))

    assert check.passed
    assert check.column_name == column


# A shape, built from a feature, so judged apart from the sales
SHAPES = pl.DataFrame(
    {"area": ["a"], "outline": [bytes.fromhex("0101000000" + "00" * 16)]}
)


def test_every_dtype_is_judged() -> None:
    assert set(DTYPES.values()) | {DType.GEOMETRY} == set(DType)


def test_a_shape_held_as_wkb_passes() -> None:
    check = ColumnType(column="outline", dtype=DType.GEOMETRY).check(
        subject=subject_of(data=SHAPES)
    )

    assert check.passed
    assert check.expected == "geometry, held as Binary"


def test_a_shape_held_as_text_fails() -> None:
    written = SHAPES.with_columns(pl.lit("POINT (0 0)").alias("outline"))

    check = ColumnType(column="outline", dtype=DType.GEOMETRY).check(
        subject=subject_of(data=written)
    )

    assert not check.passed
    assert check.measured == "String"


def test_a_column_of_another_dtype_fails() -> None:
    corrupted = SALES.with_columns(pl.col("price").cast(pl.String))

    check = ColumnType(column="price", dtype=DType.F64).check(
        subject=subject_of(data=corrupted)
    )

    assert check == Check(
        validator=ValidatorName.COLUMN_TYPE,
        column_name="price",
        passed=False,
        measured="String",
        expected="f64, held as Float64",
    )


@pytest.mark.parametrize(
    "dtype",
    [
        pl.Datetime("ns", "UTC"),
        pl.Datetime("ms", "UTC"),
        pl.Datetime("us", "Europe/London"),
    ],
)
def test_a_datetime_of_another_unit_or_zone_fails(dtype: pl.Datetime) -> None:
    corrupted = SALES.with_columns(pl.col("recorded_at").cast(dtype))

    check = ColumnType(column="recorded_at", dtype=DType.DATETIME).check(
        subject=subject_of(data=corrupted)
    )

    assert not check.passed
    assert check.measured == str(dtype)
    assert check.expected == (
        "datetime, held as Datetime(time_unit='us', time_zone='UTC')"
    )


def test_a_datetime_without_a_zone_fails() -> None:
    # The profiler refuses a time without a zone, so the subject is made by hand
    naive = SALES.with_columns(pl.col("recorded_at").dt.replace_time_zone(None))
    subject = replace(subject_of(data=SALES), data=naive.lazy())

    check = ColumnType(column="recorded_at", dtype=DType.DATETIME).check(
        subject=subject
    )

    assert not check.passed
    assert check.measured == "Datetime(time_unit='us', time_zone=None)"


def test_an_integer_of_another_width_fails() -> None:
    corrupted = SALES.with_columns(pl.col("sale_id").cast(pl.Int32))

    check = ColumnType(column="sale_id", dtype=DType.I64).check(
        subject=subject_of(data=corrupted)
    )

    assert not check.passed
    assert check.measured == "Int32"


def test_a_missing_column_has_no_dtype() -> None:
    check = ColumnType(column="street", dtype=DType.STR).check(
        subject=subject_of(data=SALES.drop("street"))
    )

    assert not check.passed
    assert check.measured is None


def test_a_column_without_nulls_passes() -> None:
    check = NotNull(column="price").check(subject=subject_of(data=SALES))

    assert check == Check(
        validator=ValidatorName.NOT_NULL,
        column_name="price",
        passed=True,
        measured="0",
        expected="no nulls",
    )


def test_a_null_fails() -> None:
    corrupted = with_nulls(data=SALES, columns=("street",), row=1)

    check = NotNull(column="street").check(subject=subject_of(data=corrupted))

    assert not check.passed
    assert check.measured == "1"


def test_a_missing_column_has_no_null_count() -> None:
    check = NotNull(column="street").check(
        subject=subject_of(data=SALES.drop("street"))
    )

    assert not check.passed
    assert check.measured is None


def test_a_number_that_is_not_finite_is_not_a_null() -> None:
    corrupted = SALES.with_columns(pl.lit(float("nan")).alias("price"))

    assert NotNull(column="price").check(subject=subject_of(data=corrupted)).passed


def test_config_becomes_structure_validators() -> None:
    assert load_validator(
        name=ValidatorName.COLUMNS_MATCH, params={"columns": ["sale_id", "price"]}
    ) == ColumnsMatch(columns=("sale_id", "price"))
    assert load_validator(
        name=ValidatorName.COLUMN_TYPE, params={"column": "price", "dtype": "f64"}
    ) == ColumnType(column="price", dtype=DType.F64)
    assert load_validator(
        name=ValidatorName.NOT_NULL, params={"column": "price"}
    ) == NotNull(column="price")


def test_an_unknown_dtype_is_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        ColumnType.model_validate({"column": "price", "dtype": "f32"})

    assert "dtype\n  Input should be 'str', 'i64'" in str(raised.value)


def test_a_column_name_that_no_declaration_allows_is_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        NotNull(column="Price")

    assert "'Price' is not a name" in str(raised.value)


def test_columns_named_twice_are_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        ColumnsMatch(columns=("price", "street", "price"))

    assert "names price more than once" in str(raised.value)


def test_no_columns_are_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        ColumnsMatch(columns=())

    assert "at least 1 item" in str(raised.value)

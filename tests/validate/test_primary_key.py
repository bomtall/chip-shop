import polars as pl
import pytest
from pydantic import ValidationError

from fryer.validate.primary_key import PrimaryKeyNotNull, PrimaryKeyUnique
from fryer.validate.registry import load_validator
from fryer.validate.validator import Check, ValidatorName
from tests.validate.subjects import SALES, subject_of, with_nulls

UNIQUE = PrimaryKeyUnique(columns=("sale_id",))
NOT_NULL = PrimaryKeyNotNull(columns=("sale_id",))


def test_a_unique_key_passes() -> None:
    check = UNIQUE.check(subject=subject_of(data=SALES))

    assert check == Check(
        validator=ValidatorName.PRIMARY_KEY_UNIQUE,
        column_name=None,
        passed=True,
        measured="0",
        expected="no two rows with the same primary key (sale_id)",
    )


def test_a_duplicated_key_fails() -> None:
    corrupted = pl.concat([SALES, SALES.head(1)])

    check = UNIQUE.check(subject=subject_of(data=corrupted))

    assert not check.passed
    # Both rows that share the key are counted
    assert check.measured == "2"


def test_a_key_of_several_columns_is_unique_as_a_whole() -> None:
    # Each street repeats, but no street does on the same day
    data = pl.DataFrame(
        {"street": ["High Street", "High Street", "Mill Lane", "Mill Lane"]},
    ).with_columns(pl.Series("day", [1, 2, 1, 2]))
    key = PrimaryKeyUnique(columns=("street", "day"))

    assert key.check(subject=subject_of(data=data)).passed
    repeated = pl.concat([data, data.tail(1)])
    assert key.check(subject=subject_of(data=repeated)).measured == "2"


def test_a_key_column_named_like_the_count_is_counted() -> None:
    data = pl.DataFrame({"rows": [1, 1], "key": [2, 2]})

    check = PrimaryKeyUnique(columns=("rows", "key")).check(
        subject=subject_of(data=data)
    )

    assert check.measured == "2"


def test_a_table_without_rows_has_a_unique_key() -> None:
    assert UNIQUE.check(subject=subject_of(data=SALES.clear())).passed


def test_a_key_without_nulls_passes() -> None:
    check = NOT_NULL.check(subject=subject_of(data=SALES))

    assert check == Check(
        validator=ValidatorName.PRIMARY_KEY_NOT_NULL,
        column_name=None,
        passed=True,
        measured="0",
        expected="no row with a null in its primary key (sale_id)",
    )


def test_a_null_in_the_key_fails() -> None:
    corrupted = with_nulls(data=SALES, columns=("sale_id",), row=1)

    check = NOT_NULL.check(subject=subject_of(data=corrupted))

    assert not check.passed
    assert check.measured == "1"


def test_a_row_null_in_two_key_columns_counts_once() -> None:
    corrupted = with_nulls(data=SALES, columns=("street", "sold_on"), row=1)
    key = PrimaryKeyNotNull(columns=("street", "sold_on"))

    assert key.check(subject=subject_of(data=corrupted)).measured == "1"


def test_a_row_null_in_one_key_column_counts() -> None:
    corrupted = with_nulls(data=SALES, columns=("street",), row=1)
    key = PrimaryKeyNotNull(columns=("street", "sold_on"))

    assert key.check(subject=subject_of(data=corrupted)).measured == "1"


@pytest.mark.parametrize("validator", [UNIQUE, NOT_NULL])
def test_a_missing_key_column_is_measured_as_none(
    validator: PrimaryKeyUnique | PrimaryKeyNotNull,
) -> None:
    check = validator.check(subject=subject_of(data=SALES.drop("sale_id")))

    assert not check.passed
    assert check.measured is None


def test_config_becomes_key_validators() -> None:
    params = {"columns": ["street", "sold_on"]}

    assert load_validator(
        name=ValidatorName.PRIMARY_KEY_UNIQUE, params=params
    ) == PrimaryKeyUnique(columns=("street", "sold_on"))
    assert load_validator(
        name=ValidatorName.PRIMARY_KEY_NOT_NULL, params=params
    ) == PrimaryKeyNotNull(columns=("street", "sold_on"))


def test_a_key_naming_a_column_twice_is_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        PrimaryKeyUnique(columns=("sale_id", "sale_id"))

    assert "names sale_id more than once" in str(raised.value)

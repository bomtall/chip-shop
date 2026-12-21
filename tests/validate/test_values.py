import polars as pl
import pytest
from pydantic import ValidationError

from fryer.validate.registry import load_validator
from fryer.validate.validator import Check, ValidatorName
from fryer.validate.values import AllowedValues, ValueRange
from tests.validate.subjects import SALES, subject_of, with_nulls, without_rows

PRICES = ValueRange(column="price", low=0, high=1000)
STREETS = AllowedValues(
    column="street", allowed=("High Street", "Mill Lane", "Church Road")
)
TYPES = pl.Enum(["detached", "terraced", "flat"])


def _with_price(*, price: float) -> pl.DataFrame:
    # The second sale's price corrupted
    return SALES.with_columns(
        pl.when(pl.int_range(pl.len()) == 1)
        .then(price)
        .otherwise(pl.col("price"))
        .alias("price")
    )


def _property_types(*types: str | None) -> pl.DataFrame:
    return pl.DataFrame({"property_type": list(types)}, schema={"property_type": TYPES})


def test_values_within_the_range_pass() -> None:
    check = PRICES.check(subject=subject_of(data=SALES))

    assert check == Check(
        validator=ValidatorName.VALUE_RANGE,
        column_name="price",
        passed=True,
        measured="99.0 to 250.5",
        expected="values from 0.0 to 1000.0",
    )


@pytest.mark.parametrize(
    ("price", "measured"), [(-1.0, "-1.0 to 100.0"), (1000.5, "99.0 to 1000.5")]
)
def test_a_value_outside_the_range_fails(price: float, measured: str) -> None:
    check = PRICES.check(subject=subject_of(data=_with_price(price=price)))

    assert not check.passed
    assert check.measured == measured


@pytest.mark.parametrize("price", [0.0, 1000.0])
def test_the_range_is_inclusive(price: float) -> None:
    assert PRICES.check(subject=subject_of(data=_with_price(price=price))).passed


@pytest.mark.parametrize("price", [float("nan"), float("inf")])
def test_a_value_that_is_not_finite_fails(price: float) -> None:
    unbounded = ValueRange(column="price", low=float("-inf"), high=float("inf"))

    check = unbounded.check(subject=subject_of(data=_with_price(price=price)))

    assert not check.passed
    assert check.measured == "99.0 to 100.0, 1 not finite"


def test_a_column_of_values_that_are_not_finite_fails() -> None:
    corrupted = SALES.with_columns(pl.lit(float("nan")).alias("price"))

    check = PRICES.check(subject=subject_of(data=corrupted))

    assert not check.passed
    assert check.measured == "3 not finite"


def test_an_identifier_is_judged_as_whole_numbers() -> None:
    ids = ValueRange(column="sale_id", low=1, high=2)

    check = ids.check(subject=subject_of(data=SALES))

    assert not check.passed
    assert check.measured == "1 to 3"


def test_the_range_is_judged_from_the_profile() -> None:
    subject = without_rows(subject=subject_of(data=_with_price(price=-1.0)))

    assert PRICES.check(subject=subject).measured == "-1.0 to 100.0"


def test_a_column_of_nulls_has_no_value_outside_the_range() -> None:
    corrupted = SALES.with_columns(pl.lit(None, dtype=pl.Float64).alias("price"))

    check = PRICES.check(subject=subject_of(data=corrupted))

    assert check.passed
    assert check.measured is None


def test_a_missing_column_has_no_range() -> None:
    check = PRICES.check(subject=subject_of(data=SALES.drop("price")))

    assert not check.passed
    assert check.measured is None


def test_a_text_column_has_no_range() -> None:
    check = ValueRange(column="street", low=0, high=1000).check(
        subject=subject_of(data=SALES)
    )

    assert not check.passed
    assert check.measured is None


def test_config_becomes_a_value_range() -> None:
    # TOML writes an open side as inf
    assert load_validator(
        name=ValidatorName.VALUE_RANGE,
        params={"column": "price", "low": 0, "high": float("inf")},
    ) == ValueRange(column="price", low=0.0, high=float("inf"))


@pytest.mark.parametrize(
    ("low", "high"), [(10.0, 1.0), (float("nan"), 1.0), (0.0, float("nan"))]
)
def test_a_range_that_is_not_ordered_is_refused(low: float, high: float) -> None:
    with pytest.raises(ValidationError) as raised:
        ValueRange(column="price", low=low, high=high)

    assert "low must not be above high" in str(raised.value)


def test_allowed_values_pass() -> None:
    check = STREETS.check(subject=subject_of(data=SALES))

    assert check == Check(
        validator=ValidatorName.ALLOWED_VALUES,
        column_name="street",
        passed=True,
        measured="0",
        expected="only the values High Street, Mill Lane, Church Road",
    )


def test_a_value_not_allowed_fails() -> None:
    corrupted = pl.concat(
        [SALES, SALES.with_columns(pl.lit("Mill Ln").alias("street"))]
    )

    check = STREETS.check(subject=subject_of(data=corrupted))

    assert not check.passed
    assert check.measured == "3"


def test_a_null_is_not_a_value() -> None:
    corrupted = with_nulls(data=SALES, columns=("street",), row=1)

    assert STREETS.check(subject=subject_of(data=corrupted)).passed


def test_an_enum_is_judged_from_its_profile() -> None:
    data = _property_types("detached", "flat", "flat", None)
    houses = AllowedValues(column="property_type", allowed=("detached", "terraced"))

    check = houses.check(subject=without_rows(subject=subject_of(data=data)))

    assert not check.passed
    assert check.measured == "2"


def test_an_enum_of_allowed_values_passes() -> None:
    data = _property_types("detached", "terraced", None)
    houses = AllowedValues(column="property_type", allowed=("detached", "terraced"))

    assert houses.check(subject=subject_of(data=data)).passed


def test_a_categorical_is_judged_by_its_text() -> None:
    corrupted = SALES.with_columns(pl.col("street").cast(pl.Categorical))
    lanes = AllowedValues(column="street", allowed=("Mill Lane",))

    assert lanes.check(subject=subject_of(data=corrupted)).measured == "2"


def test_a_missing_column_has_no_values_measured() -> None:
    check = STREETS.check(subject=subject_of(data=SALES.drop("street")))

    assert not check.passed
    assert check.measured is None


def test_a_number_column_has_no_values_measured() -> None:
    check = AllowedValues(column="price", allowed=("100.0",)).check(
        subject=subject_of(data=SALES)
    )

    assert not check.passed
    assert check.measured is None


def test_config_becomes_allowed_values() -> None:
    assert (
        load_validator(
            name=ValidatorName.ALLOWED_VALUES,
            params={
                "column": "street",
                "allowed": ["High Street", "Mill Lane", "Church Road"],
            },
        )
        == STREETS
    )


def test_no_allowed_values_are_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        AllowedValues(column="street", allowed=())

    assert "allowed\n  Tuple should have at least 1 item" in str(raised.value)


def test_an_allowed_value_given_twice_is_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        AllowedValues(column="street", allowed=("Mill Lane", "Mill Lane"))

    assert "names Mill Lane more than once" in str(raised.value)

import polars as pl
import pytest
from pydantic import ValidationError

from fryer.validate.parts import PartsWithinWhole
from fryer.validate.registry import load_validator
from fryer.validate.rejudge import READS, Reads
from fryer.validate.validator import Check, ValidatorName
from tests.validate.subjects import subject_of

# A synthetic world and its countries over two years, and a region of them,
# as an aggregate of places holds them
FIRST, SECOND = 2023, 2024
PLACES = pl.DataFrame(
    {
        "code": ["QW", "QA", "QB", "QR"] * 2,
        "grouping": [True, False, False, True] * 2,
        "year": [FIRST] * 4 + [SECOND] * 4,
        "population": [100, 60, 39, 70, 110, 70, 40, 80],
    }
)
PARAMS: dict[str, object] = {
    "column": "population",
    "by": ("year",),
    "parts": ("grouping=false",),
    "whole": ("code=QW",),
}
EXPECTED = (
    "no year whose total of population where grouping=false is above that where"
    " code=QW by more than 0"
)


def _checked(*, data: pl.DataFrame, **changed: object) -> Check:
    validator = PartsWithinWhole.model_validate(PARAMS | changed)
    return validator.check(subject=subject_of(data=data))


def test_parts_within_their_whole_each_year_pass() -> None:
    assert _checked(data=PLACES) == Check(
        validator=ValidatorName.PARTS_WITHIN_WHOLE,
        column_name="population",
        passed=True,
        measured="0",
        expected=EXPECTED,
    )


def test_a_whole_counted_as_a_part_is_caught_in_each_year_it_tips_over() -> None:
    region = pl.col("code") == "QR"
    taken = PLACES.with_columns(grouping=pl.col("grouping") & ~region)

    checked = _checked(data=taken)

    assert (checked.passed, checked.measured) == (False, "2")


@pytest.mark.parametrize(("tolerance", "passed"), [(1, True), (0.25, False)])
def test_parts_above_their_whole_pass_by_no_more_than_the_tolerance(
    *, tolerance: float, passed: bool
) -> None:
    # As a whole of fractions differs from the sum of its parts in the last
    # bits of a double: here the parts are half a person above it in the
    # second year
    above = PLACES.with_columns(
        population=pl.when(pl.col("code") == "QA")
        .then(pl.col("population") + 0.5)
        .otherwise(pl.col("population"))
    )

    checked = _checked(data=above, tolerance=tolerance)

    assert checked.passed is passed


def test_the_check_says_any_value_of_a_column_and_every_column_it_is_given() -> None:
    # As matching reads them: a row is a part if its grouping is false and its
    # code is either of two, so the check says so
    checked = _checked(
        data=PLACES, parts=("grouping=false", "code=QA", "code=QB"), whole=("code=QW",)
    )

    assert (
        "no year whose total of population where grouping=false and code=QA or QB"
        " is above that where code=QW by more than 0"
    ) in checked.expected
    assert checked.passed


def test_a_check_declared_with_no_tolerance_loads_and_checks_exactly() -> None:
    # As every declaration of it before the tolerance was: parts a hundredth
    # of a person above their whole in the second year are caught
    validator = load_validator(name=ValidatorName.PARTS_WITHIN_WHOLE, params=PARAMS)
    assert isinstance(validator, PartsWithinWhole)
    above = PLACES.with_columns(
        population=pl.when(pl.col("code") == "QA")
        .then(pl.col("population") + 0.01)
        .otherwise(pl.col("population"))
    )

    checked = validator.check(subject=subject_of(data=above))

    assert validator.tolerance == 0
    assert (checked.passed, checked.measured) == (False, "1")
    assert "is above that where code=QW by more than 0" in checked.expected


def test_a_year_without_its_whole_is_not_judged() -> None:
    # The second year's parts are more than the first's whole, but it has
    # none of its own
    without = PLACES.filter(~((pl.col("code") == "QW") & (pl.col("year") == SECOND)))

    assert _checked(data=without).passed


@pytest.mark.parametrize(
    ("data", "changed"),
    [
        (PLACES.filter(pl.col("code") != "QW"), {}),
        (PLACES.drop("grouping"), {}),
        (PLACES.with_columns(pl.col("population").cast(pl.String)), {}),
        (PLACES, {"by": ("month",)}),
    ],
)
def test_no_whole_or_a_missing_column_measures_nothing_and_fails(
    data: pl.DataFrame, changed: dict[str, object]
) -> None:
    checked = _checked(data=data, **changed)

    assert (checked.passed, checked.measured) == (False, None)


@pytest.mark.parametrize("missing", ["parts", "whole"])
def test_the_parts_and_the_whole_are_each_named(missing: str) -> None:
    with pytest.raises(ValidationError):
        PartsWithinWhole.model_validate(PARAMS | {missing: ()})


def test_it_is_declared_by_name_and_reads_the_rows() -> None:
    validator = load_validator(name=ValidatorName.PARTS_WITHIN_WHOLE, params=PARAMS)

    assert isinstance(validator, PartsWithinWhole)
    assert READS[ValidatorName.PARTS_WITHIN_WHOLE] is Reads.DATA

from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

import polars as pl
import pytest
from pydantic import ValidationError

from fryer.validate.distribution import (
    CategoryShare,
    DistinctCount,
    Kurtosis,
    Mean,
    Median,
    Quantile,
    Skew,
)
from fryer.validate.drift import Change
from fryer.validate.profile import Moments, NumberProfile
from fryer.validate.registry import load_validator
from fryer.validate.sketch import RELATIVE_ERROR
from fryer.validate.validator import Baseline, ValidatorName
from tests.validate.subjects import SALES, subject_of, without_rows

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.validate.validator import Check, Subject, Validator

TYPES = pl.Enum(["detached", "terraced", "flat"])
EVEN = pl.DataFrame({"price": [float(price) for price in range(1, 11)]})
# One very large sale among small ones, which moves the shape of the whole key
TAILED = pl.DataFrame({"price": [1.0] * 9 + [100.0]})
OPEN = float("inf")


def _property_types(*types: str) -> pl.DataFrame:
    return pl.DataFrame({"property_type": list(types)}, schema={"property_type": TYPES})


def _streets(*streets: str) -> pl.DataFrame:
    return pl.DataFrame({"street": list(streets)})


@dataclass(frozen=True, kw_only=True)
class Case:
    name: ValidatorName
    # The column and any parameter of the validator's own, as config gives them
    params: Mapping[str, object]
    clean: pl.DataFrame
    # Within no bounds the clean key is, and far from it as a baseline
    corrupted: pl.DataFrame
    low: float
    high: float
    change: Change


TRIPLED = SALES.with_columns(pl.col("price") * 3)
CASES = [
    Case(
        name=ValidatorName.MEAN,
        params={"column": "price"},
        clean=SALES,
        corrupted=TRIPLED,
        low=100,
        high=200,
        change=Change.SHARE,
    ),
    Case(
        name=ValidatorName.STANDARD_DEVIATION,
        params={"column": "price"},
        clean=SALES,
        corrupted=TRIPLED,
        low=50,
        high=100,
        change=Change.SHARE,
    ),
    Case(
        name=ValidatorName.SKEW,
        params={"column": "price"},
        clean=EVEN,
        corrupted=TAILED,
        low=-1,
        high=1,
        change=Change.AMOUNT,
    ),
    Case(
        name=ValidatorName.KURTOSIS,
        params={"column": "price"},
        clean=EVEN,
        corrupted=TAILED,
        low=1,
        high=4,
        change=Change.SHARE,
    ),
    Case(
        name=ValidatorName.MINIMUM,
        params={"column": "price"},
        clean=SALES,
        corrupted=TRIPLED,
        low=50,
        high=150,
        change=Change.SHARE,
    ),
    Case(
        name=ValidatorName.MAXIMUM,
        params={"column": "price"},
        clean=SALES,
        corrupted=TRIPLED,
        low=200,
        high=300,
        change=Change.SHARE,
    ),
    Case(
        name=ValidatorName.MEDIAN,
        params={"column": "price"},
        clean=SALES,
        corrupted=TRIPLED,
        low=50,
        high=150,
        change=Change.SHARE,
    ),
    Case(
        name=ValidatorName.QUANTILE,
        params={"column": "price", "fraction": 0.9},
        clean=EVEN,
        corrupted=TAILED,
        low=5,
        high=15,
        change=Change.SHARE,
    ),
    Case(
        name=ValidatorName.DISTINCT_COUNT,
        params={"column": "street"},
        clean=SALES,
        corrupted=_streets(*(f"Street {number}" for number in range(9))),
        low=1,
        high=5,
        change=Change.SHARE,
    ),
    Case(
        name=ValidatorName.CATEGORY_SHARE,
        params={"column": "property_type", "category": "flat"},
        clean=_property_types("detached", "flat", "flat", "terraced"),
        corrupted=_property_types("flat", "flat", "flat", "flat"),
        low=0.25,
        high=0.75,
        change=Change.SHARE,
    ),
]
IDS = [case.name.value for case in CASES]


def _validator(*, case: Case, low: float, high: float) -> Validator:
    # The minimum baseline is three keys
    return load_validator(
        name=case.name,
        params={
            **case.params,
            "low": low,
            "high": high,
            "max_change": 0.1,
            "change": case.change,
            "minimum_baseline": 3,
        },
    )


def _checked(
    *,
    case: Case,
    data: pl.DataFrame,
    baseline: int,
    low: float,
    high: float,
) -> Check:
    # The baseline is copies of the clean key
    clean = subject_of(data=case.clean).profile
    neighbours = Baseline(previous=None, neighbours=(clean,) * baseline)
    subject = replace(subject_of(data=data), baseline=neighbours)
    return _validator(case=case, low=low, high=high).check(subject=subject)


@pytest.mark.parametrize("case", CASES, ids=IDS)
def test_a_clean_key_passes_its_bounds_and_its_baseline(case: Case) -> None:
    for baseline in (0, 3):
        check = _checked(
            case=case, data=case.clean, baseline=baseline, low=case.low, high=case.high
        )

        assert check.passed
        assert check.validator is case.name
        assert check.column_name == case.params["column"]
        assert check.measured is not None


@pytest.mark.parametrize("case", CASES, ids=IDS)
def test_the_bounds_gate_the_first_keys(case: Case) -> None:
    check = _checked(
        case=case, data=case.corrupted, baseline=0, low=case.low, high=case.high
    )

    assert not check.passed
    assert check.measured is not None


@pytest.mark.parametrize("case", CASES, ids=IDS)
def test_drift_applies_only_once_the_minimum_baseline_exists(case: Case) -> None:
    # Unbounded, so only the baseline can fail the corrupted key
    def judged(*, baseline: int) -> bool:
        return _checked(
            case=case, data=case.corrupted, baseline=baseline, low=-OPEN, high=OPEN
        ).passed

    assert judged(baseline=2)
    assert not judged(baseline=3)


@pytest.mark.parametrize("case", CASES, ids=IDS)
def test_the_statistic_is_judged_from_the_profile(case: Case) -> None:
    validator = _validator(case=case, low=case.low, high=case.high)
    subject = subject_of(data=case.corrupted)

    assert (
        validator.check(subject=without_rows(subject=subject)).measured
        == validator.check(subject=subject).measured
    )


@pytest.mark.parametrize("case", CASES, ids=IDS)
def test_a_missing_column_has_no_statistic(case: Case) -> None:
    check = _checked(
        case=case, data=pl.DataFrame({"other": [1.0]}), baseline=0, low=-OPEN, high=OPEN
    )

    assert not check.passed
    assert check.measured is None


@pytest.mark.parametrize("case", CASES, ids=IDS)
def test_a_column_of_another_kind_has_no_statistic(case: Case) -> None:
    other = (
        pl.DataFrame({case.params["column"]: [1.0, 2.0]})
        if case.name in {ValidatorName.DISTINCT_COUNT, ValidatorName.CATEGORY_SHARE}
        else pl.DataFrame({case.params["column"]: ["High Street"]})
    )

    check = _checked(case=case, data=other, baseline=0, low=-OPEN, high=OPEN)

    assert not check.passed
    assert check.measured is None


@pytest.mark.parametrize(
    ("name", "column"),
    [
        (ValidatorName.MEAN, "price"),
        (ValidatorName.STANDARD_DEVIATION, "price"),
        (ValidatorName.SKEW, "price"),
        (ValidatorName.KURTOSIS, "price"),
        (ValidatorName.MINIMUM, "price"),
        (ValidatorName.MAXIMUM, "price"),
        (ValidatorName.MEDIAN, "price"),
    ],
)
def test_a_column_of_nulls_has_nothing_to_measure(
    name: ValidatorName, column: str
) -> None:
    nulls = pl.DataFrame({column: [None, None]}, schema={column: pl.Float64})
    validator = load_validator(
        name=name,
        params={
            "column": column,
            "low": 0,
            "high": 1,
            "max_change": 0,
            "change": "share",
            "minimum_baseline": 1,
        },
    )

    check = validator.check(subject=subject_of(data=nulls))

    assert check.passed
    assert check.measured is None


def test_the_measures_are_as_polars_gives_them() -> None:
    expected = TAILED.select(
        pl.col("price").std(ddof=0).alias("standard_deviation"),
        pl.col("price").skew().alias("skew"),
        pl.col("price").kurtosis(fisher=False).alias("kurtosis"),
    ).row(0, named=True)
    subject = subject_of(data=TAILED)

    for name, value in expected.items():
        validator = load_validator(
            name=ValidatorName(name),
            params={
                "column": "price",
                "low": -OPEN,
                "high": OPEN,
                "max_change": 0,
                "change": "share",
                "minimum_baseline": 1,
            },
        )
        measured = validator.check(subject=subject).measured

        assert measured is not None
        assert float(measured) == pytest.approx(value, rel=1e-12)


@pytest.mark.parametrize("validator", [Skew, Kurtosis])
def test_a_constant_column_has_no_shape_to_measure(
    validator: type[Skew | Kurtosis],
) -> None:
    constant = pl.DataFrame({"price": [5.0, 5.0, 5.0]})
    shape = validator(
        column="price",
        low=0,
        high=0,
        change=Change.SHARE,
        max_change=0,
        minimum_baseline=1,
    )

    check = shape.check(subject=subject_of(data=constant))

    assert check.passed
    assert check.measured is None


def _shape_of(*, validator: type[Skew | Kurtosis], subject: Subject) -> Check:
    shape = validator(
        column="price",
        low=1,
        high=1,
        change=Change.SHARE,
        max_change=0,
        minimum_baseline=1,
    )
    return shape.check(subject=subject)


@pytest.mark.parametrize("validator", [Skew, Kurtosis])
@pytest.mark.parametrize(
    "prices",
    [
        pytest.param([1e-79 * k for k in range(100)], id="spread near zero"),
        pytest.param([1e9, 1e9 + 2**-23], id="spread of one float beside a billion"),
    ],
)
def test_a_spread_too_small_for_the_higher_moments_has_no_shape(
    validator: type[Skew | Kurtosis], prices: list[float]
) -> None:
    subject = subject_of(data=pl.DataFrame({"price": prices}))

    check = _shape_of(validator=validator, subject=subject)

    assert check.passed
    assert check.measured is None


def test_a_power_below_a_normal_float_has_no_kurtosis() -> None:
    subject = subject_of(data=pl.DataFrame({"price": [0.0, 1.0]}))
    price = subject.profile.columns["price"]
    assert isinstance(price, NumberProfile)
    # As a combination of keys might hold them: a fourth moment above zero, but
    # the variance squared is below the smallest normal float
    tiny = price.model_copy(
        update={"moments": Moments(mean=0.0, m2=1e-155, m3=0.0, m4=5e-311)}
    )
    profile = subject.profile.model_copy(update={"columns": {"price": tiny}})

    check = _shape_of(validator=Kurtosis, subject=replace(subject, profile=profile))

    assert check.measured is None


def test_a_column_of_nulls_has_no_category_share() -> None:
    nulls = pl.DataFrame(
        {"property_type": [None, None]}, schema={"property_type": TYPES}
    )
    flats = CategoryShare(
        column="property_type",
        category="flat",
        low=0,
        high=0,
        change=Change.SHARE,
        max_change=0,
        minimum_baseline=1,
    )

    check = flats.check(subject=subject_of(data=nulls))

    assert check.passed
    assert check.measured is None


def test_a_category_share_is_of_the_values_not_the_rows() -> None:
    data = pl.DataFrame(
        {"property_type": ["flat", "detached", None, None]},
        schema={"property_type": TYPES},
    )
    flats = CategoryShare(
        column="property_type",
        category="flat",
        low=0.5,
        high=0.5,
        change=Change.SHARE,
        max_change=0,
        minimum_baseline=1,
    )

    assert flats.check(subject=subject_of(data=data)).measured == "0.5"


def test_a_category_the_column_cannot_hold_has_no_share() -> None:
    bungalows = CategoryShare(
        column="property_type",
        category="bungalow",
        low=0,
        high=1,
        change=Change.SHARE,
        max_change=1,
        minimum_baseline=1,
    )

    check = bungalows.check(subject=subject_of(data=_property_types("flat")))

    assert not check.passed
    assert check.measured is None


def test_free_text_has_no_category_share() -> None:
    lanes = CategoryShare(
        column="street",
        category="Mill Lane",
        low=0,
        high=1,
        change=Change.SHARE,
        max_change=1,
        minimum_baseline=1,
    )

    check = lanes.check(subject=subject_of(data=SALES))

    assert not check.passed
    assert check.measured is None


def test_a_distinct_count_is_measured_as_a_whole_number() -> None:
    streets = DistinctCount(
        column="street",
        low=1,
        high=5,
        change=Change.SHARE,
        max_change=0,
        minimum_baseline=1,
    )

    assert streets.check(subject=subject_of(data=SALES)).measured == "3"


def test_a_quantile_names_its_fraction() -> None:
    tenth = Quantile(
        column="price",
        fraction=0.1,
        low=0,
        high=1,
        change=Change.SHARE,
        max_change=0,
        minimum_baseline=1,
    )

    assert tenth.check(subject=subject_of(data=EVEN)).expected.startswith(
        "quantile 0.1 from 0.0 to 1.0"
    )


def test_a_category_share_names_its_category() -> None:
    flats = CategoryShare(
        column="property_type",
        category="flat",
        low=0,
        high=1,
        change=Change.SHARE,
        max_change=0,
        minimum_baseline=1,
    )

    assert flats.check(
        subject=subject_of(data=_property_types("flat"))
    ).expected.startswith("share of flat from 0.0 to 1.0")


@pytest.mark.parametrize("fraction", [-0.1, 1.1])
def test_a_quantile_outside_zero_to_one_is_refused(fraction: float) -> None:
    with pytest.raises(ValidationError) as raised:
        Quantile(
            column="price",
            fraction=fraction,
            low=0,
            high=1,
            change=Change.SHARE,
            max_change=0,
            minimum_baseline=1,
        )

    assert "fraction" in str(raised.value)


def test_a_mean_is_named_in_its_rule() -> None:
    mean = Mean(
        column="price",
        low=0,
        high=1,
        change=Change.SHARE,
        max_change=0,
        minimum_baseline=1,
    )

    assert mean.check(subject=subject_of(data=SALES)).expected.startswith(
        "mean from 0.0 to 1.0"
    )


def test_a_median_is_the_middle_value_to_within_the_sketch() -> None:
    middle = Median(
        column="price",
        low=0,
        high=10,
        change=Change.SHARE,
        max_change=0,
        minimum_baseline=1,
    )

    measured = middle.check(subject=subject_of(data=EVEN.head(5))).measured

    assert measured is not None
    assert float(measured) == pytest.approx(3, rel=RELATIVE_ERROR)


def test_a_median_of_an_even_count_is_the_mean_of_the_middle_two() -> None:
    middle = Median(
        column="price",
        low=150,
        high=250,
        change=Change.SHARE,
        max_change=0,
        minimum_baseline=1,
    )
    pair = pl.DataFrame({"price": [100.0, 300.0]})

    check = middle.check(subject=subject_of(data=pair))

    assert check.passed
    assert check.measured is not None
    assert float(check.measured) == pytest.approx(200, rel=RELATIVE_ERROR)

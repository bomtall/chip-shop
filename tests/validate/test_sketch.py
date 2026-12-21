import math
import sys
from typing import TYPE_CHECKING

import polars as pl
import pytest
from hypothesis import given
from hypothesis import strategies as st

from fryer.validate.sketch import (
    RELATIVE_ERROR,
    QuantileSketch,
    SketchError,
    bucket_counts,
    median,
    merge_sketches,
    quantile,
    sketch_from_counts,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

# Prices, temperatures and rates, and the extremes of a float: any sign, from
# the smallest float to the largest
EXTREMES = [sys.float_info.max, -sys.float_info.max, 5e-324, 1.5e-323, 1e-310]
VALUES = st.lists(
    st.floats(min_value=-1e15, max_value=1e15, allow_nan=False)
    | st.floats(allow_nan=False, allow_infinity=False)
    | st.sampled_from([0.0, -0.0, 1.0, 250_000.0, 1e-300, *EXTREMES]),
    max_size=40,
)
FRACTIONS = st.floats(min_value=0, max_value=1)
# A value on a bucket's edge may round into the next bucket, a hair outside
ROUNDING = 1e-12
# Below the smallest normal float, the floats are this far apart
GAP = 5e-324


def _sketch(*, values: Sequence[float | None]) -> QuantileSketch:
    data = pl.LazyFrame({"value": values}, schema={"value": pl.Float64})
    counts = bucket_counts(data=data, column="value").collect(engine="streaming")
    return sketch_from_counts(counts=counts)


@given(values=VALUES.filter(bool), fraction=FRACTIONS)
def test_a_quantile_is_within_the_relative_error(
    values: list[float], fraction: float
) -> None:
    true = sorted(values)[math.floor(fraction * (len(values) - 1))]

    found = quantile(sketch=_sketch(values=values), fraction=fraction)

    assert found is not None
    assert abs(found - true) <= (RELATIVE_ERROR + ROUNDING) * abs(true) + GAP


@pytest.mark.parametrize("value", EXTREMES)
def test_the_extremes_of_a_float_are_within_the_relative_error(value: float) -> None:
    found = quantile(sketch=_sketch(values=[value]), fraction=0.5)

    assert found is not None
    assert abs(found - value) <= (RELATIVE_ERROR + ROUNDING) * abs(value) + GAP


@given(first=VALUES, second=VALUES)
def test_merged_sketches_equal_the_sketch_of_both(
    first: list[float], second: list[float]
) -> None:
    merged = merge_sketches(first=_sketch(values=first), second=_sketch(values=second))

    assert merged == _sketch(values=first + second)
    assert merged == merge_sketches(
        first=_sketch(values=second), second=_sketch(values=first)
    )


def test_values_are_counted_by_sign_and_bucket() -> None:
    sketch = _sketch(values=[-2.0, -2.0, 0.0, 1.0, 100.0, 101.0])

    assert sketch == QuantileSketch(
        relative_error=RELATIVE_ERROR,
        positive={0: 1, 231: 2},
        negative={35: 2},
        zero_count=1,
    )


def test_quantiles_run_from_the_most_negative_to_the_largest() -> None:
    sketch = _sketch(values=[5.0, 0.0, -3.0, -40.0, 7.0])

    found = [quantile(sketch=sketch, fraction=f) for f in (0, 0.25, 0.5, 0.75, 1)]

    assert [round(value) for value in found if value is not None] == [-40, -3, 0, 5, 7]


def test_nulls_are_not_counted() -> None:
    assert _sketch(values=[None, 3.0, None]) == _sketch(values=[3.0])


def test_an_empty_sketch_has_no_quantile() -> None:
    assert quantile(sketch=_sketch(values=[]), fraction=0.5) is None


@given(values=VALUES.filter(bool))
def test_a_median_is_within_the_relative_error(values: list[float]) -> None:
    ordered = sorted(values)
    middle = (len(values) - 1) / 2
    lower, upper = ordered[math.floor(middle)], ordered[math.ceil(middle)]
    true = lower / 2 + upper / 2

    found = median(sketch=_sketch(values=values))

    assert found is not None
    # Each middle value is within the error of itself, so the mean of two is
    # within the error of their sizes, which is of the median when signs agree
    error = (RELATIVE_ERROR + ROUNDING) * (abs(lower) + abs(upper)) / 2
    assert abs(found - true) <= error + GAP


def test_an_even_count_has_the_mean_of_its_middle_two_as_median() -> None:
    found = median(sketch=_sketch(values=[300.0, 100.0]))

    assert found == pytest.approx(200, rel=RELATIVE_ERROR)


def test_a_median_of_the_largest_floats_does_not_overflow() -> None:
    largest = sys.float_info.max

    found = median(sketch=_sketch(values=[largest, largest]))

    assert found == pytest.approx(largest, rel=RELATIVE_ERROR)


def test_an_empty_sketch_has_no_median() -> None:
    assert median(sketch=_sketch(values=[])) is None


@pytest.mark.parametrize("fraction", [-0.1, 1.5, math.nan])
def test_a_quantile_outside_zero_to_one_is_refused(fraction: float) -> None:
    with pytest.raises(SketchError) as raised:
        quantile(sketch=_sketch(values=[1.0]), fraction=fraction)

    assert "a fraction from 0 to 1" in str(raised.value)


def test_sketches_of_different_accuracy_do_not_combine() -> None:
    coarse = QuantileSketch(
        relative_error=0.05, positive={1: 1}, negative={}, zero_count=0
    )

    with pytest.raises(SketchError) as raised:
        merge_sketches(first=_sketch(values=[1.0]), second=coarse)

    assert "one is to 0.01 and the other to 0.05" in str(raised.value)


def test_a_stored_sketch_is_read_with_its_own_accuracy() -> None:
    coarse = QuantileSketch(
        relative_error=0.5, positive={1: 1}, negative={}, zero_count=0
    )

    # gamma is 3, so bucket 1 holds (1, 3], and 2 * 3 / 4 is within half of each
    assert quantile(sketch=coarse, fraction=0.5) == 2 * 3 / 4


def test_a_sketch_reads_back_as_it_was_written() -> None:
    sketch = _sketch(values=[-2.0, 0.0, 1.5, 1e9])

    assert QuantileSketch.model_validate_json(sketch.model_dump_json()) == sketch

from datetime import date

import polars as pl
import pytest
from pydantic import ValidationError

from fryer.validate.published import (
    Condition,
    PublishedFigure,
    PublishedMean,
    PublishedMedian,
    PublishedShare,
    PublishedTotal,
    PublishedValue,
    lower_medians,
    matching,
)
from fryer.validate.registry import load_validator
from fryer.validate.rejudge import READS, Reads
from fryer.validate.validator import Check, ValidatorName
from tests.validate.subjects import subject_of

SOURCE = "https://example.org/published.csv"
QUOTE = "Table 1 - Synthetic figures"

# Synthetic sales counted per region, month, kind and price band, as an
# aggregate holds them
COUNTED = pl.DataFrame(
    {
        "region_code": ["Q12000001", "Q12000001", "Q12000001", "Q12000002"],
        "month": [date(2024, 1, 1)] * 2 + [date(2024, 2, 1)] * 2,
        "old_new": ["new", "new", "old", "new"],
        "tenure_duration": ["leasehold", "freehold", "freehold", "leasehold"],
        "band_top": [100_000, 250_000, 250_000, 400_000],
        "sales": [1, 3, 4, 2],
    }
)


# As a declaration gives them
SHARE: dict[str, object] = {
    "key": "2024",
    "label": "The share of new homes sold leasehold",
    "column": "sales",
    "where": ("old_new=new",),
    "part": ("tenure_duration=leasehold",),
    "published": 0.5,
    "max_change": 0.01,
    "change": "amount",
    "source": SOURCE,
    "quote": QUOTE,
}


def _share(**changed: object) -> PublishedShare:
    return PublishedShare.model_validate(SHARE | changed)


def _median(**changed: object) -> PublishedMedian:
    params: dict[str, object] = {
        "key": "2024",
        "label": "The median price",
        "column": "band_top",
        "weight": "sales",
        "where": (),
        "published": 250_000,
        "max_change": 0.005,
        "change": "share",
        "source": SOURCE,
        "quote": QUOTE,
    }
    return PublishedMedian.model_validate(params | changed)


def _total(**changed: object) -> PublishedTotal:
    params: dict[str, object] = {
        "key": "2024",
        "label": "The new sales in Q12000001",
        "column": "sales",
        "where": ("region_code=Q12000001", "old_new=new"),
        "published": 4,
        "max_change": 0,
        "change": "amount",
        "source": SOURCE,
        "quote": QUOTE,
    }
    return PublishedTotal.model_validate(params | changed)


def _checked(*, validator: PublishedFigure) -> Check:
    return validator.check(subject=subject_of(data=COUNTED))


def test_a_share_is_of_the_rows_where_matches() -> None:
    # Of the six new sales, three are leasehold
    checked = _checked(validator=_share())

    assert checked == Check(
        validator=ValidatorName.PUBLISHED_SHARE,
        column_name="sales",
        passed=True,
        measured="0.5",
        expected=(
            "The share of new homes sold leasehold: changed by at most 0.01 from"
            f" 0.5, as published at {SOURCE}"
        ),
    )


def test_a_share_outside_its_change_of_the_published_figure_fails() -> None:
    checked = _checked(validator=_share(published=0.52))

    assert not checked.passed
    assert checked.measured == "0.5"


def test_a_total_is_of_the_rows_where_matches() -> None:
    # Q12000001's new sales, one leasehold and three freehold
    checked = _checked(validator=_total())

    assert checked == Check(
        validator=ValidatorName.PUBLISHED_TOTAL,
        column_name="sales",
        passed=True,
        measured="4.0",
        expected=(
            "The new sales in Q12000001: changed by at most 0.0 from 4.0, as"
            f" published at {SOURCE}"
        ),
    )


def test_a_total_outside_its_change_of_the_published_figure_fails() -> None:
    checked = _checked(validator=_total(published=5))

    assert (checked.passed, checked.measured) == (False, "4.0")


def test_a_median_is_where_the_weights_reach_half_their_total() -> None:
    # Ten sales, the fifth and the sixth of them in the band to 250,000
    checked = _checked(validator=_median())

    assert checked.passed
    assert checked.measured == "250000.0"
    assert "changed by at most 0.005 of 250000.0" in checked.expected


def test_an_even_count_gives_the_lower_of_the_two_middle_values() -> None:
    data = pl.DataFrame({"band_top": [1, 2], "sales": [1, 1]})

    median = _median().figure(data=data.lazy())

    assert median == 1.0


def test_a_median_outside_its_share_of_the_published_figure_fails() -> None:
    checked = _checked(validator=_median(published=252_000))

    assert not checked.passed


def test_a_column_named_twice_may_hold_either_value() -> None:
    # Every column named must match, and either value of one named twice
    conditions = (
        Condition(column="old_new", value="new"),
        Condition(column="tenure_duration", value="leasehold"),
        Condition(column="tenure_duration", value="freehold"),
        Condition(column="region_code", value="Q12000001"),
    )

    kept = COUNTED.filter(matching(conditions=conditions))

    assert kept["sales"].to_list() == [1, 3]


def test_a_condition_compares_a_date_as_its_first_day_is_written() -> None:
    # Both of February's new sales are leasehold, and one of January's four
    validator = _share(where=("month=2024-02-01", "old_new=new"))

    assert validator.figure(data=COUNTED.lazy()) == 1


@pytest.mark.parametrize(
    "validator",
    [
        _share(where=("region=Q12000001",)),
        _share(part=("tenure=leasehold",)),
        _share(column="old_new"),
        _median(weight="tenure_duration"),
        _median(column="price"),
        _total(column="old_new"),
    ],
)
def test_a_missing_or_text_column_measures_nothing_and_fails(
    validator: PublishedFigure,
) -> None:
    checked = _checked(validator=validator)

    assert (checked.passed, checked.measured) == (False, None)


def test_a_figure_reads_the_columns_of_every_condition_and_what_it_counts() -> None:
    assert _share().read_columns() == {"old_new", "tenure_duration", "sales"}
    assert _median().read_columns() == {"band_top", "sales"}


@pytest.mark.parametrize(
    "validator",
    [
        _share(where=("region_code=Q99999999",)),
        _median(where=("old_new=other",)),
        _total(where=("old_new=other",)),
    ],
)
def test_no_rows_to_work_a_figure_out_from_fails(
    validator: PublishedFigure,
) -> None:
    checked = _checked(validator=validator)

    assert (checked.passed, checked.measured) == (False, None)


@pytest.mark.parametrize(
    "validator", [_share(key="2016"), _median(key="2016"), _total(key="2016")]
)
def test_another_key_passes_measuring_nothing(
    validator: PublishedFigure,
) -> None:
    # The figure is of one year, which only that key holds
    checked = _checked(validator=validator)

    assert (checked.passed, checked.measured) == (True, None)
    assert checked.expected.endswith("judged in key 2016 alone")


def test_each_reads_the_rows_so_a_waiver_releases_what_it_holds() -> None:
    assert READS[ValidatorName.PUBLISHED_SHARE] is Reads.DATA
    assert READS[ValidatorName.PUBLISHED_MEDIAN] is Reads.DATA
    assert READS[ValidatorName.PUBLISHED_TOTAL] is Reads.DATA


def test_a_declaration_names_each_by_its_name() -> None:
    validator = load_validator(name=ValidatorName.PUBLISHED_SHARE, params=SHARE)

    assert validator == _share()
    assert _share().where == (Condition(column="old_new", value="new"),)


def test_a_condition_may_be_given_as_one() -> None:
    given = _share(where=(Condition(column="old_new", value="new"),))

    assert given == _share()


def test_a_condition_not_written_column_equals_value_is_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        _share(where=("old_new",))

    assert "a condition is written column=value, not 'old_new'" in str(raised.value)


def test_a_figure_cited_by_an_address_that_is_not_https_is_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        _median(source="http://example.org/published.csv")

    assert "cited by an https address" in str(raised.value)


def test_a_share_names_the_part_it_is_of() -> None:
    with pytest.raises(ValidationError):
        _share(part=())


def test_lower_medians_are_worked_out_per_group() -> None:
    medians = lower_medians(
        rows=COUNTED.lazy(), value="band_top", weight="sales", by=("region_code",)
    )

    assert medians.sort("region_code").collect().rows() == [
        ("Q12000001", 250_000),
        ("Q12000002", 400_000),
    ]


# As a declaration gives a mean, of Q12000001's prices, each band counted as
# often as it has sales
MEAN: dict[str, object] = {
    "key": "2024",
    "label": "The mean price in Q12000001",
    "column": "band_top",
    "weight": "sales",
    "where": ("region_code=Q12000001",),
    "published": 230_000,
    "max_change": 0.01,
    "change": "share",
    "source": SOURCE,
    "quote": QUOTE,
}


def _mean(**changed: object) -> PublishedMean:
    return PublishedMean.model_validate(MEAN | changed)


def test_a_mean_counts_each_row_as_often_as_its_weight() -> None:
    # One sale at 100,000 and seven at 250,000
    checked = _checked(validator=_mean())

    assert checked == Check(
        validator=ValidatorName.PUBLISHED_MEAN,
        column_name="band_top",
        passed=True,
        measured="231250.0",
        expected=(
            "The mean price in Q12000001: changed by at most 0.01 of 230000.0, as"
            f" published at {SOURCE}"
        ),
    )


def test_a_mean_outside_its_share_of_the_published_figure_fails() -> None:
    checked = _checked(validator=_mean(published=240_000))

    assert (checked.passed, checked.measured) == (False, "231250.0")


def test_a_row_without_a_value_or_a_weight_counts_for_nothing_in_a_mean() -> None:
    # As a school whose results are held back counts none of its pupils
    data = pl.DataFrame(
        {
            "region_code": ["Q12000001"] * 4,
            "band_top": [100_000, None, 300_000, 900_000],
            "sales": [1, 5, 3, None],
        }
    )

    mean = _mean().figure(data=data.lazy())

    assert mean == (100_000 * 1 + 300_000 * 3) / 4


@pytest.mark.parametrize(
    "validator",
    [
        _mean(where=("region_code=Q99999999",)),
        _mean(column="old_new"),
        _mean(weight="tenure_duration"),
    ],
)
def test_a_mean_of_no_weight_or_of_text_measures_nothing_and_fails(
    validator: PublishedMean,
) -> None:
    checked = _checked(validator=validator)

    assert (checked.passed, checked.measured) == (False, None)


def test_a_mean_of_rows_weighing_nothing_measures_nothing() -> None:
    data = pl.DataFrame(
        {"region_code": ["Q12000001"], "band_top": [100_000], "sales": [0]}
    )

    assert _mean().figure(data=data.lazy()) is None


def test_a_mean_of_another_key_passes_measuring_nothing() -> None:
    checked = _checked(validator=_mean(key="2016"))

    assert (checked.passed, checked.measured) == (True, None)


def test_a_mean_reads_the_rows_and_is_declared_by_its_name() -> None:
    validator = load_validator(name=ValidatorName.PUBLISHED_MEAN, params=MEAN)

    assert validator == _mean()
    assert READS[ValidatorName.PUBLISHED_MEAN] is Reads.DATA


def _value(**changed: object) -> PublishedValue:
    params: dict[str, object] = {
        "key": "2024",
        "label": "The sales of new leasehold homes in Q12000002 in February",
        "column": "sales",
        "where": ("region_code=Q12000002", "month=2024-02-01"),
        "published": 2,
        "max_change": 0.5,
        "change": "amount",
        "source": SOURCE,
        "quote": QUOTE,
    }
    return PublishedValue.model_validate(params | changed)


def test_a_value_is_of_the_one_row_where_matches() -> None:
    checked = _checked(validator=_value())

    assert checked == Check(
        validator=ValidatorName.PUBLISHED_VALUE,
        column_name="sales",
        passed=True,
        measured="2.0",
        expected=(
            "The sales of new leasehold homes in Q12000002 in February: changed by"
            f" at most 0.5 from 2.0, as published at {SOURCE}"
        ),
    )


def test_a_value_outside_its_change_of_the_published_figure_fails() -> None:
    checked = _checked(validator=_value(published=3))

    assert (checked.passed, checked.measured) == (False, "2.0")


@pytest.mark.parametrize(
    "where",
    [("region_code=Q99999999",), ("region_code=Q12000001",)],
    ids=["no row", "three rows"],
)
def test_a_value_of_no_row_or_of_more_than_one_fails(where: tuple[str, ...]) -> None:
    # Where names one figure, so rows of two or more give none
    checked = _checked(validator=_value(where=where))

    assert (checked.passed, checked.measured) == (False, None)


def test_a_value_left_empty_measures_nothing_and_fails() -> None:
    data = pl.DataFrame({"sales": [None]}, schema={"sales": pl.Int64})

    assert _value(where=()).figure(data=data.lazy()) is None


def test_a_value_of_a_missing_or_text_column_measures_nothing() -> None:
    for validator in (_value(column="price"), _value(column="old_new")):
        assert _checked(validator=validator).measured is None


def test_a_value_reads_the_rows_and_is_named_in_a_declaration() -> None:
    params = {
        "key": "2024",
        "label": "The sales",
        "column": "sales",
        "where": ["old_new=old"],
        "published": 4,
        "max_change": 0,
        "change": "amount",
        "source": SOURCE,
        "quote": QUOTE,
    }

    validator = load_validator(name=ValidatorName.PUBLISHED_VALUE, params=params)

    assert READS[ValidatorName.PUBLISHED_VALUE] is Reads.DATA
    assert validator == _value(
        label="The sales", where=("old_new=old",), published=4, max_change=0
    )
    assert validator.check(subject=subject_of(data=COUNTED)).passed

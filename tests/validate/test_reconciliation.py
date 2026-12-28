import math
from dataclasses import replace
from typing import Literal

import polars as pl
import pytest
from pydantic import ValidationError

from fryer.core.ids import ContentHash
from fryer.run.judge import judge_key
from fryer.run.output import Built, Held
from fryer.store.interface import KeyRef
from fryer.validate.drift import Change
from fryer.validate.profiler import profile_data
from fryer.validate.reconciliation import (
    LookupKeyUnique,
    RowsConserved,
    RowsNotLost,
    RowsNotMultiplied,
    TotalConserved,
)
from fryer.validate.registry import load_validator
from fryer.validate.validator import Check, Subject, Validator, ValidatorName
from fryer.validate.waiver import Waiver
from tests.validate.subjects import JUDGED_AT, NO_BASELINE

SALES_ASSET = "example.sales"
AREAS_ASSET = "example.areas"
DERIVED = "derived.sales_by_area"
CONTENT = ContentHash("d" * 64)

# Synthetic sales and a lookup of their postcodes to areas, as a derived
# asset reads them
SALES = pl.DataFrame(
    {
        "sale_id": [1, 2, 3, 4],
        "postcode": ["QA1 1AA", "QA1 1AA", "QA2 2BB", "QA3 3CC"],
        "price": [100, 250, 99, 400],
    }
)
AREAS = pl.DataFrame(
    {"postcode": ["QA1 1AA", "QA2 2BB", "QA3 3CC"], "area": ["Q01", "Q01", "Q02"]}
)
# A new release that lists one postcode under two areas
AREAS_REPEATED = pl.concat(
    [AREAS, pl.DataFrame({"postcode": ["QA1 1AA"], "area": ["Q03"]})]
)

NOT_MULTIPLIED = RowsNotMultiplied(driving=SALES_ASSET)
NOT_LOST = RowsNotLost(driving=SALES_ASSET, max_loss=0.25)
LOOKUP_UNIQUE = LookupKeyUnique(lookup=AREAS_ASSET, columns=("postcode",))
PRICES_CONSERVED = TotalConserved(
    column="price",
    base=SALES_ASSET,
    base_column="price",
    max_change=0,
    change=Change.AMOUNT,
)
SALES_CONSERVED = RowsConserved(
    column="sales", base=SALES_ASSET, max_change=0, change=Change.AMOUNT
)


def _joined(*, areas: pl.DataFrame, how: Literal["inner", "left"]) -> pl.DataFrame:
    return SALES.join(areas, on="postcode", how=how)


def _by_area(*, areas: pl.DataFrame) -> pl.DataFrame:
    # The plan's derived shape: a join, then an aggregate that hides its rows
    return (
        _joined(areas=areas, how="left")
        .group_by("area")
        .agg(price=pl.col("price").sum(), sales=pl.len())
        .sort("area")
    )


def _subject(
    *, data: pl.DataFrame, sales: pl.DataFrame, areas: pl.DataFrame
) -> Subject:
    return Subject(
        asset=DERIVED,
        key="2024",
        data=data.lazy(),
        inputs={SALES_ASSET: sales.lazy(), AREAS_ASSET: areas.lazy()},
        profile=profile_data(data=data.lazy(), identifiers=frozenset()),
        baseline=NO_BASELINE,
        judged_at=JUDGED_AT,
    )


def _of_join(*, areas: pl.DataFrame, how: Literal["inner", "left"]) -> Subject:
    return _subject(data=_joined(areas=areas, how=how), sales=SALES, areas=areas)


def _of_aggregate(*, areas: pl.DataFrame) -> Subject:
    return _subject(data=_by_area(areas=areas), sales=SALES, areas=areas)


def test_a_join_that_keeps_its_rows_passes() -> None:
    check = NOT_MULTIPLIED.check(subject=_of_join(areas=AREAS, how="left"))

    assert check == Check(
        validator=ValidatorName.ROWS_NOT_MULTIPLIED,
        column_name=None,
        passed=True,
        measured="4",
        expected="at most 4 rows, as example.sales has",
    )


def test_a_join_that_multiplies_rows_fails() -> None:
    check = NOT_MULTIPLIED.check(subject=_of_join(areas=AREAS_REPEATED, how="left"))

    assert not check.passed
    # Both sales of the repeated postcode come out twice
    assert check.measured == "6"


def test_a_join_that_multiplies_rows_is_held() -> None:
    subject = _of_join(areas=AREAS_REPEATED, how="left")

    judgement = judge_key(
        validators=[NOT_MULTIPLIED, LOOKUP_UNIQUE],
        subject=subject,
        content=CONTENT,
        waivers=(),
    )

    held = judgement.result()
    assert isinstance(held, Held)
    assert {check.validator for check in held.failed_checks} == {
        ValidatorName.ROWS_NOT_MULTIPLIED,
        ValidatorName.LOOKUP_KEY_UNIQUE,
    }


def test_a_waiver_releases_a_multiplied_join() -> None:
    subject = _of_join(areas=AREAS_REPEATED, how="left")
    waiver = Waiver(
        asset=DERIVED,
        key="2024",
        content_hash=CONTENT,
        validator=ValidatorName.ROWS_NOT_MULTIPLIED,
        measured="6",
        reason="one postcode is split between two areas, checked with the source",
    )

    judgement = judge_key(
        validators=[NOT_MULTIPLIED],
        subject=subject,
        content=CONTENT,
        waivers=[waiver],
    )

    assert isinstance(judgement.result(), Built)
    assert judgement.waived == (waiver,)
    assert waiver.excuses(
        ref=KeyRef(asset=DERIVED, key="2024"),
        content_hash=CONTENT,
        check=judgement.checks[0],
    )


def test_a_join_that_loses_rows_within_the_tolerance_passes() -> None:
    lacking = AREAS.filter(pl.col("postcode") != "QA3 3CC")

    check = NOT_LOST.check(subject=_of_join(areas=lacking, how="inner"))

    assert check == Check(
        validator=ValidatorName.ROWS_NOT_LOST,
        column_name=None,
        passed=True,
        measured="0.25",
        expected="at most 0.25 of the rows of example.sales lost",
    )


def test_a_join_that_loses_rows_beyond_the_tolerance_fails() -> None:
    lacking = AREAS.filter(pl.col("postcode") != "QA1 1AA")

    check = NOT_LOST.check(subject=_of_join(areas=lacking, how="inner"))

    assert not check.passed
    assert check.measured == "0.5"


def test_a_join_that_multiplies_rows_loses_none() -> None:
    check = NOT_LOST.check(subject=_of_join(areas=AREAS_REPEATED, how="left"))

    assert check.passed
    assert check.measured == "0.0"


def test_an_empty_driving_input_loses_nothing() -> None:
    empty = SALES.clear()
    subject = _subject(data=empty, sales=empty, areas=AREAS)

    assert NOT_LOST.check(subject=subject).measured == "0.0"
    assert NOT_MULTIPLIED.check(subject=subject).passed


def test_a_lookup_with_unique_join_keys_passes() -> None:
    check = LOOKUP_UNIQUE.check(subject=_of_join(areas=AREAS, how="left"))

    assert check == Check(
        validator=ValidatorName.LOOKUP_KEY_UNIQUE,
        column_name=None,
        passed=True,
        measured="0",
        expected="no two rows of example.areas with the same join key (postcode)",
    )


def test_lookup_rows_without_a_join_key_multiply_nothing() -> None:
    # Postcodes with no area yet; a join matches no null, so none repeats
    unkeyed = pl.DataFrame(
        {"postcode": [None, None], "area": ["Q04", "Q05"]},
        schema={"postcode": pl.String, "area": pl.String},
    )
    areas = pl.concat([AREAS, unkeyed])
    subject = _of_join(areas=areas, how="left")

    assert NOT_MULTIPLIED.check(subject=subject).passed
    check = LOOKUP_UNIQUE.check(subject=subject)
    assert check.passed
    assert check.measured == "0"


def test_a_total_beyond_64_bits_is_exact() -> None:
    # Two values that would wrap a 64-bit total, and one no Int64 holds
    largest = 2**63 + 5
    wide = pl.DataFrame({"price": pl.Series([largest, largest], dtype=pl.UInt64)})
    subject = _subject(data=wide, sales=wide, areas=AREAS)

    check = PRICES_CONSERVED.check(subject=subject)

    assert check.passed
    assert check.measured == str(2 * largest)


def test_an_aggregate_that_hides_a_multiplied_join_is_caught() -> None:
    # Fewer rows than the sales, so only the lookup and the totals show it
    subject = _of_aggregate(areas=AREAS_REPEATED)

    assert NOT_MULTIPLIED.check(subject=subject).passed
    checks = [
        validator.check(subject=subject)
        for validator in (LOOKUP_UNIQUE, SALES_CONSERVED, PRICES_CONSERVED)
    ]
    assert [check.measured for check in checks] == ["2", "6", "1199"]
    assert not any(check.passed for check in checks)


def test_an_aggregate_that_sums_back_to_its_base_passes() -> None:
    subject = _of_aggregate(areas=AREAS)

    assert PRICES_CONSERVED.check(subject=subject) == Check(
        validator=ValidatorName.TOTAL_CONSERVED,
        column_name="price",
        passed=True,
        measured="849",
        expected="total changed by at most 0.0 from 849, the total of price in"
        " example.sales",
    )
    assert SALES_CONSERVED.check(subject=subject) == Check(
        validator=ValidatorName.ROWS_CONSERVED,
        column_name="sales",
        passed=True,
        measured="4",
        expected="total changed by at most 0.0 from 4, the rows of example.sales",
    )


def test_a_left_join_keeps_a_row_without_a_match_in_the_total() -> None:
    lacking = AREAS.filter(pl.col("postcode") != "QA3 3CC")

    # Its sale is counted under a null area
    assert SALES_CONSERVED.check(subject=_of_aggregate(areas=lacking)).passed


def test_a_total_may_change_by_a_share_of_its_base() -> None:
    kept = SALES.filter(pl.col("postcode") != "QA3 3CC")
    by_postcode = kept.group_by("postcode").agg(sales=pl.len())
    subject = _subject(data=by_postcode, sales=SALES, areas=AREAS)
    loose = RowsConserved(
        column="sales", base=SALES_ASSET, max_change=0.25, change=Change.SHARE
    )

    assert loose.check(subject=subject).passed
    assert not SALES_CONSERVED.check(subject=subject).passed


def _missing_cases() -> list[tuple[Validator, Subject]]:
    by_area = _of_aggregate(areas=AREAS)
    unread = replace(by_area, inputs={})
    return [
        (NOT_MULTIPLIED, unread),
        (NOT_LOST, unread),
        (LOOKUP_UNIQUE, unread),
        (PRICES_CONSERVED, unread),
        (SALES_CONSERVED, unread),
        (LookupKeyUnique(lookup=AREAS_ASSET, columns=("street",)), by_area),
        (
            TotalConserved(
                column="price",
                base=SALES_ASSET,
                base_column="street",
                max_change=0,
                change=Change.AMOUNT,
            ),
            by_area,
        ),
        (
            RowsConserved(
                column="area", base=SALES_ASSET, max_change=0, change=Change.AMOUNT
            ),
            by_area,
        ),
    ]


@pytest.mark.parametrize(
    ("validator", "subject"),
    _missing_cases(),
    ids=[
        "multiplied without the input",
        "lost without the input",
        "lookup without the input",
        "total without the input",
        "rows without the input",
        "a join key the lookup lacks",
        "a base column the input lacks",
        "a total of text",
    ],
)
def test_what_is_not_there_to_reconcile_is_measured_as_none(
    validator: Validator, subject: Subject
) -> None:
    check = validator.check(subject=subject)

    assert not check.passed
    assert check.measured is None


def test_an_input_not_read_says_what_it_is_compared_with() -> None:
    unread = replace(_of_aggregate(areas=AREAS), inputs={})

    assert (
        NOT_MULTIPLIED.check(subject=unread).expected
        == "at most as many rows as example.sales has"
    )
    assert (
        SALES_CONSERVED.check(subject=unread).expected
        == "total the same as the rows of example.sales"
    )


def test_config_becomes_reconciliation_validators() -> None:
    assert (
        load_validator(
            name=ValidatorName.ROWS_NOT_MULTIPLIED, params={"driving": SALES_ASSET}
        )
        == NOT_MULTIPLIED
    )
    assert (
        load_validator(
            name=ValidatorName.TOTAL_CONSERVED,
            params={
                "column": "price",
                "base": SALES_ASSET,
                "base_column": "price",
                "max_change": 0,
                "change": "amount",
            },
        )
        == PRICES_CONSERVED
    )


@pytest.mark.parametrize("max_loss", [-0.1, 1.1])
def test_a_loss_outside_a_share_is_refused(max_loss: float) -> None:
    with pytest.raises(ValidationError):
        RowsNotLost(driving=SALES_ASSET, max_loss=max_loss)


@pytest.mark.parametrize("max_change", [-1, math.inf])
def test_a_conserved_change_out_of_range_is_refused(max_change: float) -> None:
    with pytest.raises(ValidationError) as raised:
        RowsConserved(
            column="sales", base=SALES_ASSET, max_change=max_change, change=Change.SHARE
        )

    assert "max_change" in str(raised.value)


def test_an_input_that_is_not_an_asset_name_is_refused() -> None:
    with pytest.raises(ValidationError):
        RowsNotMultiplied(driving="no dot")

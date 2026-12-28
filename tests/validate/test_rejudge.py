from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.core.ids import ContentHash
from fryer.store.interface import KeyRef
from fryer.validate.completeness import (
    NullRate,
    NullRateChange,
    RowCountBounds,
    RowCountChange,
)
from fryer.validate.dates import DateRange, Freshness, NotInTheFuture
from fryer.validate.distribution import (
    CategoryShare,
    DistinctCount,
    Kurtosis,
    Maximum,
    Mean,
    Median,
    Minimum,
    Quantile,
    Skew,
    StandardDeviation,
)
from fryer.validate.drift import Change
from fryer.validate.formats import Format, TextFormat
from fryer.validate.primary_key import PrimaryKeyUnique
from fryer.validate.profile_rows import profile_of, profile_rows
from fryer.validate.profiler import profile_data
from fryer.validate.registry import VALIDATORS
from fryer.validate.rejudge import (
    READS,
    Reads,
    Ruling,
    StoredJudgement,
    Verdict,
    rejudge,
    waive,
)
from fryer.validate.structure import NotNull
from fryer.validate.validator import NO_INPUTS, Baseline, Check, Subject, ValidatorName
from fryer.validate.values import ValueRange
from fryer.validate.waiver import Waiver

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fryer.validate.validator import Validator

REF = KeyRef(asset="example.sales", key="2024")
CONTENT = ContentHash("a" * 64)
# Synthetic sales of one year, judged the morning after the last
SALES = pl.DataFrame(
    {
        "sale_id": [1, 2, 3],
        "price": [100.0, 250.5, 99.0],
        "sold_on": [date(2024, 1, 31), date(2024, 2, 1), date(2024, 3, 1)],
        "postcode": ["AA1 1AA", "BB2 2BB", "CC3 3CC"],
        "tenure": pl.Series(["F", "L", "F"], dtype=pl.Enum(["F", "L"])),
    }
)
JUDGED_AT = datetime(2024, 3, 2, 6, 0, tzinfo=UTC)
PREVIOUS = profile_data(data=SALES.head(2).lazy(), identifiers=frozenset({"sale_id"}))
BASELINE = Baseline(previous=PREVIOUS, neighbours=())
DRIFT = {"max_change": 0.5, "change": Change.SHARE, "minimum_baseline": 1}

# One of every validator that reads the profile alone, each passing SALES
BY_PROFILE: tuple[Validator, ...] = (
    RowCountBounds(low=1, high=10),
    NotNull(column="price"),
    NullRate(column="price", maximum=0.1),
    DateRange(column="sold_on", earliest=date(2024, 1, 1), latest=date(2024, 12, 31)),
    ValueRange(column="price", low=0, high=1_000_000),
    Mean(column="price", low=0, high=1000, **DRIFT),
    StandardDeviation(column="price", low=0, high=1000, **DRIFT),
    Skew(
        column="price",
        low=-10,
        high=10,
        max_change=10,
        change=Change.AMOUNT,
        minimum_baseline=1,
    ),
    Kurtosis(
        column="price",
        low=0,
        high=10,
        max_change=10,
        change=Change.AMOUNT,
        minimum_baseline=1,
    ),
    Minimum(column="price", low=0, high=1000, **DRIFT),
    Maximum(column="price", low=0, high=1000, **DRIFT),
    Median(column="price", low=0, high=1000, **DRIFT),
    Quantile(column="price", fraction=0.9, low=0, high=1000, **DRIFT),
    DistinctCount(column="postcode", low=1, high=10, **DRIFT),
    CategoryShare(column="tenure", category="F", low=0, high=1, **DRIFT),
    NotInTheFuture(column="sold_on"),
    Freshness(column="sold_on", limit=timedelta(days=45)),
    RowCountChange(max_change=1, change=Change.SHARE),
    NullRateChange(column="price", max_change=0, change=Change.AMOUNT),
)
UNIQUE = PrimaryKeyUnique(columns=("sale_id",))
POSTCODE = TextFormat(column="postcode", format=Format.POSTCODE)
TOO_FEW = RowCountBounds(low=5, high=10)
UNIQUE_POSTCODE = PrimaryKeyUnique(columns=("postcode",))


def _subject(*, data: pl.DataFrame) -> Subject:
    return Subject(
        asset=REF.asset,
        key=REF.key,
        data=data.lazy(),
        inputs=NO_INPUTS,
        profile=profile_data(data=data.lazy(), identifiers=frozenset({"sale_id"})),
        baseline=BASELINE,
        judged_at=JUDGED_AT,
    )


def _held(
    *, validators: Sequence[Validator], data: pl.DataFrame = SALES
) -> StoredJudgement:
    # Judged once with its rows; what is kept is the profile, as the ledger's
    # rows, and the checks
    subject = _subject(data=data)
    rows = profile_rows(content=CONTENT, profile=subject.profile)
    return StoredJudgement(
        ref=REF,
        content_hash=CONTENT,
        profile=profile_of(rows=rows),
        baseline=BASELINE,
        judged_at=JUDGED_AT,
        checks=tuple(validator.check(subject=subject) for validator in validators),
    )


def _waiver(*, check: Check) -> Waiver:
    assert check.measured is not None
    return Waiver(
        asset=REF.asset,
        key=REF.key,
        content_hash=CONTENT,
        validator=check.validator,
        column_name=check.column_name,
        measured=check.measured,
        reason="checked against the source",
    )


def test_every_validator_of_a_built_key_says_what_it_reads() -> None:
    assert set(READS) == set(VALIDATORS)


def test_every_validator_that_reads_the_profile_is_judged_here() -> None:
    by_profile = {name for name, reads in READS.items() if reads is Reads.PROFILE}

    assert {validator.name for validator in BY_PROFILE} == by_profile


@pytest.mark.parametrize("validator", BY_PROFILE, ids=lambda v: v.name)
def test_a_validator_of_the_profile_judges_it_again_as_it_did_with_the_rows(
    validator: Validator,
) -> None:
    stored = _held(validators=[validator])

    ruling = rejudge(stored=stored, validators=[validator], waivers=())

    assert ruling.checks == stored.checks
    assert ruling.verdict is Verdict.PASSED


def test_a_validator_taken_to_read_the_profile_cannot_read_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The rows are not there to judge, so it fails rather than pass on none
    monkeypatch.setitem(READS, ValidatorName.TEXT_FORMAT, Reads.PROFILE)

    with pytest.raises(pl.exceptions.NoDataError):
        rejudge(stored=_held(validators=[POSTCODE]), validators=[POSTCODE], waivers=())


def test_a_waiver_releases_a_held_key_with_no_rebuild() -> None:
    stored = _held(validators=[TOO_FEW, *BY_PROFILE])
    (failed,) = [check for check in stored.checks if not check.passed]
    waiver = _waiver(check=failed)

    ruling = rejudge(stored=stored, validators=[TOO_FEW, *BY_PROFILE], waivers=[waiver])

    assert ruling.verdict is Verdict.PASSED
    assert ruling.waived == (waiver,)
    assert ruling.failing() == ()
    assert failed in ruling.checks


def test_a_held_key_stays_held_without_a_waiver() -> None:
    stored = _held(validators=[TOO_FEW])

    ruling = rejudge(stored=stored, validators=[TOO_FEW], waivers=())

    assert ruling == Ruling(
        ref=stored.ref,
        content_hash=stored.content_hash,
        verdict=Verdict.HELD,
        checks=stored.checks,
        waived=(),
    )
    assert ruling.failing() == stored.checks


@pytest.mark.parametrize(
    "update",
    [
        pytest.param({"content_hash": "b" * 64}, id="of other content"),
        pytest.param({"measured": "4"}, id="of another measurement"),
        pytest.param({"key": "2025"}, id="of another key"),
    ],
)
def test_a_waiver_of_something_else_releases_nothing(update: dict[str, str]) -> None:
    stored = _held(validators=[TOO_FEW])
    waiver = _waiver(check=stored.checks[0]).model_copy(update=update)

    ruling = rejudge(stored=stored, validators=[TOO_FEW], waivers=[waiver])

    assert ruling.verdict is Verdict.HELD
    assert ruling.waived == ()


def test_a_changed_threshold_releases_a_held_key() -> None:
    stored = _held(validators=[TOO_FEW])

    ruling = rejudge(
        stored=stored, validators=[RowCountBounds(low=1, high=10)], waivers=()
    )

    assert ruling.verdict is Verdict.PASSED
    assert ruling.checks[0].passed


def test_a_tightened_threshold_holds_a_key_that_passed() -> None:
    stored = _held(validators=[RowCountBounds(low=1, high=10)])

    ruling = rejudge(
        stored=stored, validators=[RowCountBounds(low=1, high=2)], waivers=()
    )

    assert ruling.verdict is Verdict.HELD
    assert [check.expected for check in ruling.failing()] == ["between 1 and 2 rows"]


def test_a_validator_dropped_since_no_longer_holds_the_key() -> None:
    stored = _held(validators=[TOO_FEW, NotNull(column="price")])

    ruling = rejudge(stored=stored, validators=[NotNull(column="price")], waivers=())

    assert ruling.verdict is Verdict.PASSED
    assert [check.validator for check in ruling.checks] == [ValidatorName.NOT_NULL]


DUPLICATED = pl.concat([SALES, SALES.head(1)])


MISPLACED = SALES.with_columns(postcode=pl.Series(["AA1 1AA", "NOT A POSTCODE", None]))


@pytest.mark.parametrize(
    ("validator", "data"),
    [
        pytest.param(UNIQUE, DUPLICATED, id="a key used twice"),
        pytest.param(POSTCODE, MISPLACED, id="a value of no shape"),
    ],
)
def test_a_failed_check_of_the_rows_needs_the_rows_judged_again(
    validator: Validator, data: pl.DataFrame
) -> None:
    # Configured as it was, it may judge them otherwise now: its threshold,
    # its parameters or a format's shapes are outside the data id
    stored = _held(validators=[validator, *BY_PROFILE], data=data)
    assert not all(check.passed for check in stored.checks)

    ruling = rejudge(stored=stored, validators=[validator, *BY_PROFILE], waivers=())

    assert ruling.verdict is Verdict.DATA_NEEDED
    assert [check.validator for check in ruling.checks] == [
        each.name for each in BY_PROFILE
    ]


def test_no_rows_are_judged_again_while_the_profile_holds_the_key() -> None:
    # Judging the rows again could not release it, as the profile still fails
    stored = _held(validators=[TOO_FEW, UNIQUE], data=DUPLICATED)

    ruling = rejudge(stored=stored, validators=[TOO_FEW, UNIQUE], waivers=())

    assert ruling.verdict is Verdict.HELD
    assert [check.validator for check in ruling.failing()] == [
        ValidatorName.ROW_COUNT_BOUNDS
    ]


def test_a_passed_check_of_the_rows_stands_with_no_read_of_them() -> None:
    stored = _held(validators=[TOO_FEW, UNIQUE, POSTCODE])
    waiver = _waiver(check=stored.checks[0])

    ruling = rejudge(
        stored=stored, validators=[TOO_FEW, UNIQUE, POSTCODE], waivers=[waiver]
    )

    assert ruling.verdict is Verdict.PASSED
    assert ruling.checks == stored.checks


def test_a_waiver_releases_a_check_of_the_rows() -> None:
    stored = _held(validators=[UNIQUE], data=DUPLICATED)
    waiver = _waiver(check=stored.checks[0])

    ruling = rejudge(stored=stored, validators=[UNIQUE], waivers=[waiver])

    assert ruling.verdict is Verdict.PASSED
    assert ruling.waived == (waiver,)


@pytest.mark.parametrize(
    ("judged_by", "validators"),
    [
        pytest.param([TOO_FEW], [TOO_FEW, UNIQUE], id="added since"),
        pytest.param(
            [TOO_FEW, UNIQUE, UNIQUE_POSTCODE],
            [TOO_FEW, UNIQUE],
            id="one of two dropped",
        ),
        pytest.param([TOO_FEW, UNIQUE], [TOO_FEW, POSTCODE], id="replaced since"),
    ],
)
def test_validators_of_the_rows_changed_since_need_the_rows_judged(
    judged_by: list[Validator], validators: list[Validator]
) -> None:
    stored = _held(validators=judged_by)
    waiver = _waiver(check=stored.checks[0])

    ruling = rejudge(stored=stored, validators=validators, waivers=[waiver])

    assert ruling.verdict is Verdict.DATA_NEEDED


def test_a_failing_check_of_the_rows_dropped_since_no_longer_holds_the_key() -> None:
    stored = _held(validators=[UNIQUE, NotNull(column="price")], data=DUPLICATED)

    ruling = rejudge(stored=stored, validators=[NotNull(column="price")], waivers=())

    assert ruling.verdict is Verdict.PASSED
    assert [check.validator for check in ruling.checks] == [ValidatorName.NOT_NULL]


def test_a_failing_check_of_the_rows_not_matched_since_needs_the_rows_judged() -> None:
    # Which of the two still configured judged what failed cannot be known
    stored = _held(validators=[UNIQUE, UNIQUE_POSTCODE], data=DUPLICATED)
    assert not all(check.passed for check in stored.checks)

    ruling = rejudge(stored=stored, validators=[UNIQUE], waivers=())

    assert ruling.verdict is Verdict.DATA_NEEDED
    assert ruling.checks == ()


def test_a_key_still_failing_is_held_whatever_reads_the_rows() -> None:
    stored = _held(validators=[TOO_FEW])

    ruling = rejudge(stored=stored, validators=[TOO_FEW, UNIQUE], waivers=())

    assert ruling.verdict is Verdict.HELD


def test_a_check_is_waived_only_where_its_waiver_matches_it() -> None:
    # Two checks of one validator and column, as two configs would give: the
    # waiver names what one measured, so the other still holds the key
    subject = _subject(data=SALES)
    first = TOO_FEW.check(subject=subject)
    second = first.model_copy(update={"measured": "4"})

    ruling = waive(
        ref=REF,
        content_hash=CONTENT,
        checks=[first, second],
        waivers=[_waiver(check=first)],
    )

    assert ruling.verdict is Verdict.HELD
    assert ruling.failing() == (second,)


@pytest.mark.parametrize(
    ("validators", "waived", "verdict"),
    [
        pytest.param(BY_PROFILE, (), Verdict.PASSED, id="every check passes"),
        pytest.param([TOO_FEW], (TOO_FEW,), Verdict.PASSED, id="a failure waived"),
        pytest.param([TOO_FEW], (), Verdict.HELD, id="a failure not waived"),
    ],
)
def test_a_new_key_is_waived_as_a_held_one_is(
    validators: Sequence[Validator],
    waived: tuple[Validator, ...],
    verdict: Verdict,
) -> None:
    subject = _subject(data=SALES)
    checks = [validator.check(subject=subject) for validator in validators]
    waivers = [_waiver(check=validator.check(subject=subject)) for validator in waived]

    ruling = waive(ref=REF, content_hash=CONTENT, checks=checks, waivers=waivers)

    assert ruling.verdict is verdict

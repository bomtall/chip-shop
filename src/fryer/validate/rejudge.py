import io
from collections import Counter
from enum import StrEnum, auto
from typing import TYPE_CHECKING

import polars as pl

from fryer.core.clock import UtcDatetime
from fryer.core.frozen import FrozenModel
from fryer.core.ids import ContentHash
from fryer.store.interface import KeyRef
from fryer.validate.profile import Profile
from fryer.validate.validator import (
    NO_INPUTS,
    Baseline,
    Check,
    Subject,
    ValidatorName,
)
from fryer.validate.waiver import Waiver

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.validate.validator import Validator


class Reads(StrEnum):
    # What a validator judges a key by
    PROFILE = auto()
    # The rows, or their schema, which a stored profile does not hold
    DATA = auto()


# Every validator of a built key. One that reads the data cannot be judged
# again from a stored profile, so a stored check of it that holds the key is
# settled by judging the rows again, or by a waiver. allowed_values reads an
# enum's counts from the profile but free text's from the rows, so it is taken
# as reading the data
READS: Mapping[ValidatorName, Reads] = {
    ValidatorName.ROW_COUNT_BOUNDS: Reads.PROFILE,
    ValidatorName.COLUMNS_MATCH: Reads.DATA,
    ValidatorName.COLUMN_TYPE: Reads.DATA,
    ValidatorName.NOT_NULL: Reads.PROFILE,
    ValidatorName.PRIMARY_KEY_UNIQUE: Reads.DATA,
    ValidatorName.PRIMARY_KEY_NOT_NULL: Reads.DATA,
    ValidatorName.NULL_RATE: Reads.PROFILE,
    ValidatorName.DATE_RANGE: Reads.PROFILE,
    ValidatorName.NO_DATE_GAPS: Reads.DATA,
    ValidatorName.VALUE_RANGE: Reads.PROFILE,
    ValidatorName.ALLOWED_VALUES: Reads.DATA,
    ValidatorName.MEAN: Reads.PROFILE,
    ValidatorName.STANDARD_DEVIATION: Reads.PROFILE,
    ValidatorName.SKEW: Reads.PROFILE,
    ValidatorName.KURTOSIS: Reads.PROFILE,
    ValidatorName.MINIMUM: Reads.PROFILE,
    ValidatorName.MAXIMUM: Reads.PROFILE,
    ValidatorName.MEDIAN: Reads.PROFILE,
    ValidatorName.QUANTILE: Reads.PROFILE,
    ValidatorName.DISTINCT_COUNT: Reads.PROFILE,
    ValidatorName.CATEGORY_SHARE: Reads.PROFILE,
    ValidatorName.NOT_IN_THE_FUTURE: Reads.PROFILE,
    ValidatorName.FRESHNESS: Reads.PROFILE,
    ValidatorName.ROW_COUNT_CHANGE: Reads.PROFILE,
    ValidatorName.NULL_RATE_CHANGE: Reads.PROFILE,
    ValidatorName.TEXT_FORMAT: Reads.DATA,
    ValidatorName.ROWS_NOT_MULTIPLIED: Reads.DATA,
    ValidatorName.ROWS_NOT_LOST: Reads.DATA,
    ValidatorName.LOOKUP_KEY_UNIQUE: Reads.DATA,
    ValidatorName.TOTAL_CONSERVED: Reads.DATA,
    ValidatorName.ROWS_CONSERVED: Reads.DATA,
    ValidatorName.PUBLISHED_SHARE: Reads.DATA,
    ValidatorName.PUBLISHED_MEDIAN: Reads.DATA,
    ValidatorName.PUBLISHED_TOTAL: Reads.DATA,
    ValidatorName.PUBLISHED_MEAN: Reads.DATA,
    ValidatorName.PUBLISHED_VALUE: Reads.DATA,
    ValidatorName.PARTS_WITHIN_WHOLE: Reads.DATA,
}


class Verdict(StrEnum):
    # Every check passes, or a waiver excuses it, so the key may be published
    PASSED = auto()
    HELD = auto()
    # Nothing the profile shows fails, but a check of the rows held the key, or
    # the validators that read them are not those that judged it, so only
    # judging its rows again can release it
    DATA_NEEDED = auto()


class StoredJudgement(FrozenModel):
    # What was kept when a key was judged and held: enough to judge it again
    # with no rebuild and no read of its rows
    ref: KeyRef
    content_hash: ContentHash
    profile: Profile
    # As the key was first judged, so the same validators give the same answer
    baseline: Baseline
    judged_at: UtcDatetime
    checks: tuple[Check, ...]


class Ruling(FrozenModel):
    # What today's validators and waivers make of a judged key's checks; the
    # runner's own record of judging a key is fryer.run.judgement.Judgement
    ref: KeyRef
    content_hash: ContentHash
    verdict: Verdict
    # Every check as it stands now
    checks: tuple[Check, ...]
    # The waivers that excuse a failing check, for the ledger to record
    waived: tuple[Waiver, ...]

    def failing(self) -> tuple[Check, ...]:
        # The checks that hold the key: failed, and excused by no waiver
        return tuple(
            check
            for check in self.checks
            if not check.passed and not self._excused(check=check)
        )

    def _excused(self, *, check: Check) -> bool:
        return _excused(
            ref=self.ref,
            content_hash=self.content_hash,
            check=check,
            waivers=self.waived,
        )


def waive(
    *,
    ref: KeyRef,
    content_hash: ContentHash,
    checks: Sequence[Check],
    waivers: Sequence[Waiver],
) -> Ruling:
    # Which checks the committed waivers excuse, as a run judges a new key
    return _judged(
        ref=ref,
        content_hash=content_hash,
        checks=checks,
        waivers=waivers,
        data_judged=True,
    )


def rejudge(
    *,
    stored: StoredJudgement,
    validators: Sequence[Validator],
    waivers: Sequence[Waiver],
) -> Ruling:
    # A held key judged again with today's validators and waivers from what was
    # stored, so a waiver or a changed threshold releases it with no rebuild
    subject = Subject(
        asset=stored.ref.asset,
        key=stored.ref.key,
        data=_UNREADABLE,
        # Not stored with a judgement, so a reconciliation, which reads them,
        # finds none and measures nothing, as it is never run here
        inputs=NO_INPUTS,
        profile=stored.profile,
        baseline=stored.baseline,
        judged_at=stored.judged_at,
    )
    by_profile = [
        validator.check(subject=subject)
        for validator in validators
        if READS[validator.name] is Reads.PROFILE
    ]
    of_data = [check for check in stored.checks if READS[check.validator] is Reads.DATA]
    # A validator that reads the data cannot be run here, so which column it
    # judges is not known, only how many of each there are. A stored check
    # stands only while as many of its validator are configured as judged the
    # key, and while it holds nothing: one dropped since no longer holds it, one
    # whose count changed cannot be matched, and one that failed, unwaived, may
    # pass now, as its threshold, its parameters or a format's shapes may have
    # been loosened, outside the data id, so only judging the rows again can
    # settle the last two. One that passed needs no read of the rows on its own
    reading = Counter(
        validator.name
        for validator in validators
        if READS[validator.name] is Reads.DATA
    )
    judged = Counter(check.validator for check in of_data)
    standing = [
        check
        for check in of_data
        if reading[check.validator] == judged[check.validator]
        and (
            check.passed
            or _excused(
                ref=stored.ref,
                content_hash=stored.content_hash,
                check=check,
                waivers=waivers,
            )
        )
    ]
    return _judged(
        ref=stored.ref,
        content_hash=stored.content_hash,
        checks=[*by_profile, *standing],
        waivers=waivers,
        data_judged=reading == Counter(check.validator for check in standing),
    )


def _excused(
    *,
    ref: KeyRef,
    content_hash: ContentHash,
    check: Check,
    waivers: Sequence[Waiver],
) -> bool:
    return any(
        waiver.excuses(ref=ref, content_hash=content_hash, check=check)
        for waiver in waivers
    )


def _judged(
    *,
    ref: KeyRef,
    content_hash: ContentHash,
    checks: Sequence[Check],
    waivers: Sequence[Waiver],
    data_judged: bool,
) -> Ruling:
    waived = tuple(
        waiver
        for waiver in waivers
        if any(
            waiver.excuses(ref=ref, content_hash=content_hash, check=check)
            for check in checks
        )
    )
    held = Ruling(
        ref=ref,
        content_hash=content_hash,
        verdict=Verdict.HELD,
        checks=tuple(checks),
        waived=waived,
    )
    if held.failing():
        return held
    verdict = Verdict.PASSED if data_judged else Verdict.DATA_NEEDED
    return held.model_copy(update={"verdict": verdict})


# Fails as soon as anything reads it, so a validator taken to read only the
# profile cannot judge rows that are not there and pass
_UNREADABLE = pl.scan_csv(io.BytesIO(b""))

from typing import TYPE_CHECKING

from fryer.store.interface import KeyRef
from fryer.store.ledger_export import (
    StepAction,
    StepOutcome,
    VersionRow,
    VersionStatus,
)
from fryer.validate.rejudge import StoredJudgement
from fryer.validate.validator import Check

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fryer.core.ids import DataId, RunId
    from fryer.store.ledger_export import CheckRow, StepRow
    from fryer.validate.profile import Profile
    from fryer.validate.validator import Baseline


def held_version(
    *,
    ref: KeyRef,
    attempt: StepRow,
    versions: Sequence[VersionRow],
    built: DataId,
) -> VersionRow | None:
    """Give the version a key's last attempt held, if it may be judged again.

    attempt is the step the key's last attempt stopped at. Only content held
    by its checks, of the data id the key would be built with now, may be
    released: built again it would come out the same, so judging what was
    kept is judging what a rebuild would make.
    """
    if (attempt.action, attempt.outcome) != (StepAction.VALIDATE, StepOutcome.HELD):
        return None
    return next(
        (
            version
            for version in versions
            if version.run == attempt.run
            and KeyRef(asset=version.asset, key=version.key) == ref
            and version.status == VersionStatus.HELD
            and version.data_id == built
        ),
        None,
    )


def stored_judgement(
    *,
    version: VersionRow,
    attempt: StepRow,
    checks: Sequence[CheckRow],
    profile: Profile,
    baseline: Baseline,
) -> StoredJudgement:
    """Give what the ledger kept of judging a held version, to judge it again.

    The ledger does not keep which keys made the baseline, so it is given as
    the key would be compared now, as a rebuild would be.
    """
    ref = KeyRef(asset=version.asset, key=version.key)
    return StoredJudgement(
        ref=ref,
        content_hash=version.content_hash,
        profile=profile,
        baseline=baseline,
        # Its validate step starts as it is judged, as the runner records it
        judged_at=attempt.started_at,
        checks=tuple(
            Check(
                validator=check.validator,
                column_name=check.column_name,
                passed=check.passed,
                measured=check.measured,
                expected=check.expected,
            )
            for check in checks
            if check.run == version.run
            and KeyRef(asset=check.asset, key=check.key) == ref
            and check.content_hash == version.content_hash
        ),
    )


def judged_again(*, version: VersionRow, run: RunId, passed: bool) -> VersionRow:
    # Recorded again by the run that judged it, as every judged version is, so
    # the held record stays as it was and a release is published as any is
    return VersionRow.model_validate(
        {
            **version.model_dump(),
            "run": run,
            "status": VersionStatus.PENDING if passed else VersionStatus.HELD,
        }
    )

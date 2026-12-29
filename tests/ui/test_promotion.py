from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import proof_level
from fryer.core.ids import RunId
from fryer.store.exported import NOTHING, exported
from fryer.store.ledger_export import (
    RunOutcome,
    RunRow,
    SnapshotEntryRow,
    StepAction,
    StepOutcome,
    StepRow,
    VersionRow,
    VersionStatus,
)
from fryer.ui.promotion import AssetPromotion, PromotionState, promotions
from tests.store.sample_export import GIT_SHA, IMAGE, SALES, sample_time
from tests.ui.promotion_rows import (
    ALIASED,
    ENDED,
    FOURTH,
    KEY,
    PROMOTED,
    REASON,
    THIRD,
    WAITING,
    content,
    promotion_rows,
    version,
)
from tests.ui.space import exported_space

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.store.exported import Exported

FULL, KEYS = proof_level(verify="full"), proof_level(verify="keys:1")
PROOFS = {SALES: FULL, ALIASED: KEYS}


def promotion_space(*, folder: Path) -> Path:
    # The tree a console page is given, as the fourth run exported it
    return exported_space(folder=folder, rows=promotion_rows(), run=FOURTH)


def _decided(
    *,
    asset: str,
    state: PromotionState,
    trusted: int,
    decided_under: str | None,
    proof: str | None,
) -> AssetPromotion:
    return AssetPromotion(
        asset=asset,
        state=state,
        decided_in=FOURTH,
        reason=None,
        rebuilt=0,
        differ=0,
        trusted=trusted,
        decided_under=decided_under,
        proof=proof,
    )


PROMOTIONS = (
    _decided(
        asset=ALIASED,
        state=PromotionState.ALIASED,
        trusted=1,
        decided_under="keys:1",
        proof="keys:1",
    ),
    _decided(
        asset=ENDED,
        state=PromotionState.HOLD_ENDED,
        trusted=0,
        decided_under=None,
        proof=None,
    ),
    _decided(
        asset=PROMOTED,
        state=PromotionState.PROMOTED,
        trusted=0,
        decided_under="full",
        proof=None,
    ),
    AssetPromotion(
        asset=WAITING,
        state=PromotionState.WAITING,
        decided_in=None,
        reason=None,
        rebuilt=1,
        differ=1,
        trusted=0,
        decided_under=None,
        proof=None,
    ),
    AssetPromotion(
        asset=SALES,
        state=PromotionState.HELD,
        decided_in=FOURTH,
        reason=REASON,
        rebuilt=2,
        differ=1,
        trusted=0,
        decided_under="keys:2",
        proof="full",
    ),
)


def _known(*, tmp_path: Path) -> Exported:
    return exported(root=promotion_space(folder=tmp_path))


def test_each_asset_shows_how_promotion_stands_with_its_reason_and_proof(
    tmp_path: Path,
) -> None:
    assert promotions(exported=_known(tmp_path=tmp_path), proofs=PROOFS) == PROMOTIONS


def test_a_held_asset_counts_the_rebuilds_its_hold_left_pending(
    tmp_path: Path,
) -> None:
    # Sales 2024 came out as readers see it and 2025 did not; both wait still
    (held,) = (
        each
        for each in promotions(exported=_known(tmp_path=tmp_path), proofs={})
        if each.asset == SALES
    )

    assert (held.rebuilt, held.differ) == (2, 1)


def test_a_decision_of_a_run_that_published_nothing_moved_nothing(
    tmp_path: Path,
) -> None:
    known = _known(tmp_path=tmp_path)
    unpublished = known.model_copy(
        update={
            "snapshot_entries": tuple(
                each for each in known.snapshot_entries if each.run != FOURTH
            )
        }
    )

    found = {
        each.asset: each.state
        for each in promotions(exported=unpublished, proofs=PROOFS)
    }

    assert found[PROMOTED] == PromotionState.ALIASED


def test_a_space_no_run_has_recorded_in_has_nothing_to_promote() -> None:
    assert promotions(exported=NOTHING, proofs=PROOFS) == ()


@pytest.mark.parametrize("asset", [ALIASED, ENDED])
def test_an_asset_rebuilt_in_the_run_that_decided_it_waits(
    tmp_path: Path, asset: str
) -> None:
    # A run decides before it plans, so a hold it ends, as the change was
    # changed again, or an alias, is followed by a rebuild of that run's own
    rebuilt = version(
        run=FOURTH,
        asset=asset,
        key=KEY,
        content_hash=content(label=f"{asset} rebuilt again"),
        label=f"{asset} rebuilt again",
        status=VersionStatus.PENDING,
    )
    root = exported_space(
        folder=tmp_path, rows=[*promotion_rows(), rebuilt], run=FOURTH
    )

    (found,) = (
        each
        for each in promotions(exported=exported(root=root), proofs={})
        if each.asset == asset
    )

    assert (found.state, found.decided_in, found.rebuilt, found.differ) == (
        PromotionState.WAITING,
        FOURTH,
        1,
        1,
    )


def test_a_promotion_a_rollback_withdrew_is_not_shown_promoted(
    tmp_path: Path,
) -> None:
    # A fifth run rolls back to the third: readers see the old content again,
    # the promoted version is rejected, and no promote step is recorded
    fifth = RunId("sample-run-5")
    at = sample_time(day=5, minute=0)
    rows = promotion_rows()
    rolled_back = [
        row.model_copy(update={"status": VersionStatus.REJECTED})
        if isinstance(row, VersionRow) and row.asset == PROMOTED
        else row
        for row in rows
    ]
    restored = [
        row.model_copy(update={"run": fifth})
        for row in rows
        if isinstance(row, SnapshotEntryRow) and row.run == THIRD
    ]
    root = exported_space(
        folder=tmp_path,
        rows=[
            *rolled_back,
            *restored,
            RunRow(
                run=fifth,
                started_at=at,
                ended_at=at,
                git_sha=GIT_SHA,
                git_dirty=False,
                image_digest=IMAGE,
                outcome=RunOutcome.SUCCEEDED,
            ),
            StepRow(
                run=fifth,
                action=StepAction.ROLLBACK,
                asset=None,
                key=None,
                started_at=at,
                ended_at=at,
                bytes_written=0,
                spend_gbp=0.0,
                outcome=StepOutcome.SUCCEEDED,
                error=None,
                proof_kind=None,
                proof_keys=None,
            ),
        ],
        run=fifth,
    )

    (found,) = (
        each
        for each in promotions(exported=exported(root=root), proofs={})
        if each.asset == PROMOTED
    )

    assert (found.state, found.decided_in) == (PromotionState.ROLLED_BACK, FOURTH)

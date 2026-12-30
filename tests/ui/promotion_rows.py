from typing import TYPE_CHECKING

from fryer.core.declaration import proof_level
from fryer.core.ids import ContentHash, DataId, RunId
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
from tests.store.sample_export import (
    CONFIG,
    ENVIRONMENT,
    GIT_SHA,
    IMAGE,
    RAW,
    RAW_2024,
    RAW_2025,
    SALES,
    SALES_2024,
    SALES_2025,
    sample_rows,
    sample_time,
    synthetic_hash,
)

if TYPE_CHECKING:
    from fryer.core.declaration import AssetName, Key
    from fryer.store.ledger_export import Row

# Two runs after the sample's: the third rebuilds, the fourth decides
THIRD, FOURTH = RunId("sample-run-3"), RunId("sample-run-4")
# One asset for each way promotion can stand; sales is held
ALIASED, PROMOTED = "example.aliased", "example.promoted"
WAITING, ENDED = "example.waiting", "example.hold_ended"
KEY = "2024"
REASON = (
    "1 of 2 keys rebuilt differ from what readers see, and the change is not"
    " declared: examples/land_registry.price_paid/golden.toml is unchanged since"
    " commit 0123abcd, which built what readers see; 2025: 3 more rows"
)
OLD, NEW = (
    ContentHash(synthetic_hash(label="old content")),
    ContentHash(synthetic_hash(label="new content")),
)
SALES_2025_REBUILT = ContentHash(synthetic_hash(label="sales 2025 rebuilt"))
NEW_CODE = synthetic_hash(label="new code")


def content(*, label: str) -> ContentHash:
    return ContentHash(synthetic_hash(label=label))


def data_id(*, label: str) -> DataId:
    return DataId(synthetic_hash(label=f"data id {label}"))


def promotion_rows() -> list[Row]:
    # The sample export's rows, and two runs in which promotion decides
    sample = [row for table in sample_rows().values() for row in table]
    return [
        *sample,
        *_runs(),
        *_versions(),
        *_steps(),
        *_snapshot(run=THIRD, moved=OLD),
        *_snapshot(run=FOURTH, moved=NEW),
    ]


def _runs() -> list[RunRow]:
    return [
        RunRow(
            run=run,
            started_at=sample_time(day=day, minute=0),
            ended_at=sample_time(day=day, minute=5),
            git_sha=GIT_SHA,
            git_dirty=False,
            image_digest=IMAGE,
            outcome=outcome,
        )
        for run, day, outcome in (
            (THIRD, 3, RunOutcome.SUCCEEDED),
            (FOURTH, 4, RunOutcome.HELD),
        )
    ]


def version(  # noqa: PLR0913 - one version, whole
    *,
    run: RunId,
    asset: AssetName,
    key: Key,
    content_hash: ContentHash,
    label: str,
    status: VersionStatus,
) -> VersionRow:
    return VersionRow(
        run=run,
        asset=asset,
        key=key,
        content_hash=content_hash,
        data_id=data_id(label=label),
        code_hash=NEW_CODE,
        config_hash=CONFIG,
        environment_hash=ENVIRONMENT,
        inputs_hash=synthetic_hash(label=f"inputs {label}"),
        bytes=1_000,
        status=status,
    )


def _versions() -> list[VersionRow]:
    pending, aliased = VersionStatus.PENDING, VersionStatus.ALIASED
    return [
        # Sales rebuilt by new code: 2024 as readers see it, 2025 not
        version(
            run=THIRD,
            asset=SALES,
            key="2024",
            content_hash=SALES_2024,
            label="sales 2024 rebuilt",
            status=pending,
        ),
        version(
            run=THIRD,
            asset=SALES,
            key="2025",
            content_hash=SALES_2025_REBUILT,
            label="sales 2025 rebuilt",
            status=pending,
        ),
        # Rebuilt the night before its alias, and a key its proof level
        # trusted, aliased the night it was decided with no rebuild
        version(
            run=THIRD,
            asset=ALIASED,
            key=KEY,
            content_hash=content(label=ALIASED),
            label="aliased rebuilt",
            status=aliased,
        ),
        version(
            run=FOURTH,
            asset=ALIASED,
            key="2025",
            content_hash=content(label=f"{ALIASED} 2025"),
            label="aliased trusted",
            status=aliased,
        ),
        version(
            run=THIRD,
            asset=PROMOTED,
            key=KEY,
            content_hash=NEW,
            label="promoted",
            status=VersionStatus.PUBLISHED,
        ),
        # Rebuilt the night of the decisions, to be decided by the next run
        version(
            run=FOURTH,
            asset=WAITING,
            key=KEY,
            content_hash=content(label=f"{WAITING} rebuilt"),
            label="waiting",
            status=pending,
        ),
    ]


def promote(
    *,
    run: RunId,
    asset: AssetName,
    outcome: StepOutcome,
    error: str | None,
    proof: str | None,
) -> StepRow:
    at = sample_time(day=4 if run == FOURTH else 3, minute=1)
    return StepRow(
        run=run,
        action=StepAction.PROMOTE,
        asset=asset,
        key=None,
        started_at=at,
        ended_at=at,
        bytes_written=0,
        spend_gbp=0.0,
        outcome=outcome,
        error=error,
        proof_kind=None if proof is None else proof_level(verify=proof).kind,
        proof_keys=None if proof is None else proof_level(verify=proof).keys,
    )


def _steps() -> list[StepRow]:
    succeeded = StepOutcome.SUCCEEDED
    return [
        promote(
            run=THIRD,
            asset=ENDED,
            outcome=StepOutcome.HELD,
            error="held once",
            proof="full",
        ),
        # Held under a level its declaration has changed from since
        promote(
            run=FOURTH,
            asset=SALES,
            outcome=StepOutcome.HELD,
            error=REASON,
            proof="keys:2",
        ),
        promote(
            run=FOURTH,
            asset=ALIASED,
            outcome=succeeded,
            error=None,
            proof="keys:1",
        ),
        promote(
            run=FOURTH, asset=PROMOTED, outcome=succeeded, error=None, proof="full"
        ),
        # The end of a hold decides nothing, so is under no level
        promote(
            run=FOURTH,
            asset=ENDED,
            outcome=StepOutcome.SKIPPED,
            error=None,
            proof=None,
        ),
    ]


def _snapshot(*, run: RunId, moved: ContentHash) -> list[SnapshotEntryRow]:
    # Every key readers see; the promoted asset's key moves in the fourth
    seen = {
        (RAW, "2024"): RAW_2024,
        (RAW, "2025"): RAW_2025,
        (SALES, "2024"): SALES_2024,
        (SALES, "2025"): SALES_2025,
        (ALIASED, KEY): content(label=ALIASED),
        (ALIASED, "2025"): content(label=f"{ALIASED} 2025"),
        (PROMOTED, KEY): moved,
        (WAITING, KEY): content(label=WAITING),
        (ENDED, KEY): content(label=ENDED),
    }
    return [
        SnapshotEntryRow(run=run, asset=asset, key=key, content_hash=hashed)
        for (asset, key), hashed in seen.items()
    ]

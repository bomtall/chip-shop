import json
from datetime import UTC, datetime, timedelta
from enum import StrEnum, auto
from pathlib import Path
from typing import TYPE_CHECKING

from fryer.core.ids import ContentHash, DataId, RunId
from fryer.run.output import (
    OUTPUTS,
    AgainstOutput,
    AssetChange,
    AssetFreshness,
    Built,
    Command,
    Differed,
    Expected,
    Failed,
    Held,
    HeldAsset,
    HeldKey,
    KeyState,
    LogicPart,
    Matched,
    Output,
    PlannedKey,
    PlanOutput,
    Rebuilds,
    Removed,
    Reproduced,
    RetainOutput,
    RollbackOutput,
    RunOutput,
    Skipped,
    StatusOutput,
    Unbuilt,
    VerifyOutput,
    Withdrawn,
    output_json,
)
from fryer.store.ledger_export import RunOutcome, RunRow, StepOutcome
from fryer.validate.validator import Check, ValidatorName, measured_text
from tests.store.sample_export import (
    FIRST,
    GIT_SHA,
    IMAGE,
    RAW,
    SALES,
    SALES_2024,
    SALES_2025,
    sample_time,
    synthetic_hash,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

SCHEMAS = Path(__file__).parents[2] / "schemas"

# The examples go on from the sample ledger export's two runs. Run 3 rebuilds
# sales after a code change: 2024 comes out the same, but 2025's new content is
# not the content its waiver names, so it is held, and raw 2026 fails to fetch
THIRD = RunId("sample-run-3")
SALES_2025_REBUILT = ContentHash(synthetic_hash(label="sales 2025 rebuilt"))
THIRD_RUN = RunRow(
    run=THIRD,
    started_at=sample_time(day=3, minute=0),
    ended_at=sample_time(day=3, minute=8),
    git_sha=GIT_SHA,
    git_dirty=False,
    image_digest=IMAGE,
    outcome=RunOutcome.FAILED,
)


# Promotion holds the whole of this one in run 3: a change not declared
POSTCODES = "ons.postcode_directory"


class FileKind(StrEnum):
    SCHEMA = auto()
    EXAMPLE = auto()


def held_postcodes() -> HeldAsset:
    # As run 3's promotion step held it
    return HeldAsset(
        asset=POSTCODES,
        reason=(
            "1 of 1 keys rebuilt differ from what readers see, and the change is"
            f" not declared: examples/{POSTCODES}/golden.toml is unchanged since"
            f" commit {GIT_SHA}, which built what readers see; 2024-11: 12 fewer rows"
        ),
        run=THIRD,
    )


def held_check() -> Check:
    # As the validator returns it; the same check holds 2025 in the ledger sample
    return Check(
        validator=ValidatorName.ROW_COUNT_BOUNDS,
        column_name=None,
        passed=False,
        measured=measured_text(value=410_000),
        expected="between 500000 and 2000000 rows",
    )


def _planned(
    *, asset: str, key: str, state: KeyState, reason: str, size: int | None
) -> PlannedKey:
    return PlannedKey(
        asset=asset, key=key, state=state, reason=reason, estimated_bytes=size
    )


def sample_plan() -> PlanOutput:
    # The plan the morning after run 3, in the order a run takes the keys
    return PlanOutput(
        planned_at=sample_time(day=4, minute=0),
        keys=(
            _planned(
                asset=RAW,
                key="2026",
                state=KeyState.FAILED,
                reason="the last fetch failed",
                size=50_000_000,
            ),
            _planned(
                asset=RAW,
                key="2027",
                state=KeyState.UNAVAILABLE,
                reason="the source does not offer it yet",
                size=None,
            ),
            _planned(
                asset=RAW,
                key="2025",
                state=KeyState.CURRENT,
                reason="data id matches",
                size=None,
            ),
            _planned(
                asset=RAW,
                key="2024",
                state=KeyState.CURRENT,
                reason="data id matches",
                size=None,
            ),
            _planned(
                asset=SALES,
                key="2024",
                state=KeyState.STALE,
                reason="config changed",
                size=48_000_000,
            ),
            _planned(
                asset=SALES,
                key="2026",
                state=KeyState.MISSING,
                reason="never built",
                size=52_000_000,
            ),
            _planned(
                asset=SALES,
                key="2025",
                state=KeyState.FAILED,
                reason="held by row_count_bounds",
                size=49_000_000,
            ),
        ),
    )


def sample_run() -> RunOutput:
    return RunOutput(
        run=THIRD_RUN,
        results=(
            Failed(
                asset=RAW,
                key="2026",
                outcome=StepOutcome.FAILED,
                error="HTTP 503 from data.example.org",
            ),
            Built(
                asset=SALES,
                key="2024",
                outcome=StepOutcome.SUCCEEDED,
                content_hash=SALES_2024,
            ),
            Held(
                asset=SALES,
                key="2025",
                outcome=StepOutcome.HELD,
                content_hash=SALES_2025_REBUILT,
                failed_checks=(held_check(),),
            ),
            Skipped(asset=SALES, key="2026", outcome=StepOutcome.SKIPPED),
        ),
    )


def sample_status() -> StatusOutput:
    return StatusOutput(
        checked_at=sample_time(day=4, minute=0),
        last_run=THIRD_RUN,
        held=(
            HeldKey(
                asset=SALES,
                key="2025",
                content_hash=SALES_2025_REBUILT,
                failed_checks=(held_check(),),
                run=THIRD,
            ),
        ),
        held_assets=(held_postcodes(),),
        freshness=(
            AssetFreshness(
                asset=SALES,
                newest_key="2025",
                # The second run published 2025, released by its waiver
                changed_at=sample_time(day=2, minute=5),
            ),
            AssetFreshness(
                asset=RAW,
                newest_key="2025",
                changed_at=sample_time(day=1, minute=10),
            ),
        ),
    )


# A pull request that tidies sales' cleaning, with its golden left alone, and
# adds a column to the postcodes, declared by a golden it regenerated
PULL_REQUEST = synthetic_hash(label="pull request")[:40]
REGIONS = "ons.regions_december_2023"


def _change(  # noqa: PLR0913 - one field each, as the output holds them
    *,
    asset: str,
    expected: Expected,
    changed: tuple[LogicPart, ...],
    golden_keys: tuple[str, ...],
    upstream: tuple[str, ...],
    proof: str,
    rebuilds: Rebuilds,
    reason: str,
) -> AssetChange:
    return AssetChange(
        asset=asset,
        expected=expected,
        changed=changed,
        golden_keys=golden_keys,
        upstream=upstream,
        proof=proof,
        rebuilds=rebuilds,
        reason=reason,
    )


def sample_against() -> AgainstOutput:
    return AgainstOutput(
        against="main",
        commit=GIT_SHA,
        head=PULL_REQUEST,
        dirty=False,
        hashing_changed=False,
        assets=(
            _change(
                asset=SALES,
                expected=Expected.ALIAS_OR_HOLD,
                changed=(LogicPart.CODE,),
                golden_keys=(),
                upstream=(),
                proof="keys:2",
                rebuilds=Rebuilds.DRAWN_KEYS,
                reason=(
                    f"code changed; examples/{SALES}/golden.toml is unchanged,"
                    " so keys:2 rebuilds 2 of its keys drawn by the new logic,"
                    " and any key whose inputs moved since it was built; the rest"
                    " alias unrebuilt if those rebuild as readers see them, and"
                    " the asset holds whole if one differs, as nothing declares it"
                ),
            ),
            _change(
                asset=POSTCODES,
                expected=Expected.PROMOTE,
                changed=(LogicPart.CONFIG,),
                golden_keys=("2024-11",),
                upstream=(),
                proof="full",
                rebuilds=Rebuilds.EVERY_KEY,
                reason=(
                    f"config changed; examples/{POSTCODES}/golden.toml changed for"
                    " 2024-11, which declares it, so each key rebuilt to other"
                    " content is promoted, with the rest of the asset"
                ),
            ),
            _change(
                asset=REGIONS,
                expected=Expected.UNCHANGED,
                changed=(),
                golden_keys=(),
                upstream=(),
                proof="full",
                rebuilds=Rebuilds.NOTHING,
                reason="same code, config and environment: nothing rebuilds",
            ),
        ),
    )


def sample_verify() -> VerifyOutput:
    # Run 3 rebuilt the morning after by the same commit in a newer image: 2024
    # comes out as recorded, 2025 does not, by the same logic, and the
    # postcodes are no longer declared
    return VerifyOutput(
        verified_at=sample_time(day=4, minute=30),
        run=THIRD_RUN,
        head=GIT_SHA,
        dirty=False,
        image_digest=f"sha256:{synthetic_hash(label='newer image')}",
        keys=(
            Matched(
                asset=SALES,
                key="2024",
                outcome=Reproduced.MATCHED,
                data_id=DataId(synthetic_hash(label="data id 2024 rebuilt")),
                recorded=SALES_2024,
                changed=(),
            ),
            Differed(
                asset=SALES,
                key="2025",
                outcome=Reproduced.DIFFERED,
                data_id=DataId(synthetic_hash(label="data id 2025 rebuilt")),
                recorded=SALES_2025_REBUILT,
                changed=(),
                rebuilt=ContentHash(synthetic_hash(label="sales 2025 verified")),
            ),
            Unbuilt(
                asset=POSTCODES,
                key="2024-11",
                outcome=Reproduced.UNBUILT,
                data_id=DataId(synthetic_hash(label="data id postcodes")),
                recorded=ContentHash(synthetic_hash(label="postcodes rebuilt")),
                changed=(),
                error=f"{POSTCODES} is no longer declared",
            ),
        ),
    )


def sample_rollback() -> RollbackOutput:
    # The morning after run 2, whose release of sales 2025 is taken back: readers
    # see run 1's snapshot again, which held no sales 2025
    return RollbackOutput(
        run=RunRow(
            run=RunId("sample-rollback"),
            started_at=sample_time(day=2, minute=30),
            ended_at=sample_time(day=2, minute=31),
            git_sha=GIT_SHA,
            git_dirty=False,
            image_digest=IMAGE,
            outcome=RunOutcome.SUCCEEDED,
        ),
        to=FIRST,
        withdrawn=(
            Withdrawn(
                asset=SALES,
                key="2025",
                withdrawn=SALES_2025,
                restored=None,
                rejected=True,
            ),
        ),
    )


RETAINED_AT = datetime(2026, 12, 5, 2, 0, tzinfo=UTC)
# Built by a run killed before it recorded the version
KILLED = ContentHash(synthetic_hash(label="killed build"))


def sample_retain() -> RetainOutput:
    # A month and more after run 2 replaced run 1's snapshot: run 1's goes, and
    # with it its sales 2024, which a later rebuild replaced, while a version
    # killed before it was recorded left an object that nothing points at
    return RetainOutput(
        retained_at=RETAINED_AT,
        dry_run=False,
        replaced_before=RETAINED_AT - timedelta(days=30),
        pinned=(),
        snapshots=(FIRST,),
        objects=(
            Removed(content_hash=SALES_2024, bytes=1_200),
            Removed(content_hash=KILLED, bytes=900),
        ),
    )


SAMPLES: Mapping[Command, Callable[[], Output]] = {
    Command.PLAN: sample_plan,
    Command.RUN: sample_run,
    Command.STATUS: sample_status,
    # A backfill says what it did as a run does
    Command.BACKFILL: sample_run,
    Command.PLAN_AGAINST: sample_against,
    Command.VERIFY: sample_verify,
    Command.ROLLBACK: sample_rollback,
    Command.RETAIN: sample_retain,
}


def file_path(*, command: Command, kind: FileKind) -> Path:
    return SCHEMAS / f"{command}.{kind}.json"


def schema_json(*, command: Command) -> str:
    # Sorted, because the order pydantic writes a schema in is not part of it
    schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        **OUTPUTS[command].model_json_schema(mode="serialization"),
    }
    return json.dumps(schema, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def expected_text(*, command: Command, kind: FileKind) -> str:
    if kind is FileKind.SCHEMA:
        return schema_json(command=command)
    return output_json(output=SAMPLES[command]())

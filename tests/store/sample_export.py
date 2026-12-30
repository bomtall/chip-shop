import hashlib
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import polars as pl

from fryer.core.ids import ContentHash, DataId, RunId
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import (
    ROWS,
    CheckRow,
    FetchRow,
    InputRow,
    ProbeOutcome,
    ProbeRow,
    ProfileRow,
    Row,
    RunOutcome,
    RunRow,
    SnapshotEntryRow,
    StepAction,
    StepOutcome,
    StepRow,
    Table,
    VersionRow,
    VersionStatus,
    WaiverRow,
    to_frame,
)
from fryer.validate.validator import ValidatorName

if TYPE_CHECKING:
    from pathlib import Path

RAW = "raw.land_registry.price_paid"
SALES = "land_registry.price_paid"
FIRST, SECOND = RunId("sample-run-1"), RunId("sample-run-2")


def synthetic_hash(*, label: str) -> str:
    # Synthetic, but shaped like the SHA-256 hashes a real export holds
    return hashlib.sha256(label.encode()).hexdigest()


RAW_2024 = ContentHash(synthetic_hash(label="raw 2024"))
RAW_2025 = ContentHash(synthetic_hash(label="raw 2025"))
SALES_2024 = ContentHash(synthetic_hash(label="sales 2024"))
SALES_2025 = ContentHash(synthetic_hash(label="sales 2025"))
DATA_2024 = DataId(synthetic_hash(label="data id 2024"))
DATA_2025 = DataId(synthetic_hash(label="data id 2025"))
CODE, CONFIG = synthetic_hash(label="code"), synthetic_hash(label="config")
ENVIRONMENT, FETCH_CODE = (
    synthetic_hash(label="environment"),
    synthetic_hash(label="fetch code"),
)
GIT_SHA = synthetic_hash(label="commit")[:40]
IMAGE = f"sha256:{synthetic_hash(label='image')}"


def sample_time(*, day: int, minute: int) -> datetime:
    return datetime(2026, 11, day, 2, minute, tzinfo=UTC)


def _runs() -> list[RunRow]:
    return [
        RunRow(
            run=FIRST,
            started_at=sample_time(day=1, minute=0),
            ended_at=sample_time(day=1, minute=10),
            git_sha=GIT_SHA,
            git_dirty=False,
            image_digest=IMAGE,
            outcome=RunOutcome.HELD,
        ),
        RunRow(
            run=SECOND,
            started_at=sample_time(day=2, minute=0),
            ended_at=sample_time(day=2, minute=5),
            git_sha=GIT_SHA,
            git_dirty=False,
            image_digest=IMAGE,
            outcome=RunOutcome.SUCCEEDED,
        ),
    ]


def _steps() -> list[StepRow]:
    # One step a minute keeps the timeline easy to read; none spends or errors
    return [
        StepRow(
            run=FIRST,
            action=StepAction.PREFLIGHT,
            asset=None,
            key=None,
            started_at=sample_time(day=1, minute=0),
            ended_at=sample_time(day=1, minute=1),
            bytes_written=0,
            spend_gbp=0.0,
            outcome=StepOutcome.SUCCEEDED,
            error=None,
            proof_kind=None,
            proof_keys=None,
        ),
        StepRow(
            run=FIRST,
            action=StepAction.PROBE,
            asset=RAW,
            key=None,
            started_at=sample_time(day=1, minute=1),
            ended_at=sample_time(day=1, minute=2),
            bytes_written=0,
            spend_gbp=0.0,
            outcome=StepOutcome.SUCCEEDED,
            error=None,
            proof_kind=None,
            proof_keys=None,
        ),
        StepRow(
            run=FIRST,
            action=StepAction.PLAN,
            asset=None,
            key=None,
            started_at=sample_time(day=1, minute=2),
            ended_at=sample_time(day=1, minute=3),
            bytes_written=0,
            spend_gbp=0.0,
            outcome=StepOutcome.SUCCEEDED,
            error=None,
            proof_kind=None,
            proof_keys=None,
        ),
        StepRow(
            run=FIRST,
            action=StepAction.FETCH,
            asset=RAW,
            key="2024",
            started_at=sample_time(day=1, minute=3),
            ended_at=sample_time(day=1, minute=4),
            bytes_written=150_000_000,
            spend_gbp=0.0,
            outcome=StepOutcome.SUCCEEDED,
            error=None,
            proof_kind=None,
            proof_keys=None,
        ),
        StepRow(
            run=FIRST,
            action=StepAction.FETCH,
            asset=RAW,
            key="2025",
            started_at=sample_time(day=1, minute=4),
            ended_at=sample_time(day=1, minute=5),
            bytes_written=120_000_000,
            spend_gbp=0.0,
            outcome=StepOutcome.SUCCEEDED,
            error=None,
            proof_kind=None,
            proof_keys=None,
        ),
        StepRow(
            run=FIRST,
            action=StepAction.BUILD,
            asset=SALES,
            key="2024",
            started_at=sample_time(day=1, minute=5),
            ended_at=sample_time(day=1, minute=6),
            bytes_written=40_000_000,
            spend_gbp=0.0,
            outcome=StepOutcome.SUCCEEDED,
            error=None,
            proof_kind=None,
            proof_keys=None,
        ),
        StepRow(
            run=FIRST,
            action=StepAction.BUILD,
            asset=SALES,
            key="2025",
            started_at=sample_time(day=1, minute=6),
            ended_at=sample_time(day=1, minute=7),
            bytes_written=32_000_000,
            spend_gbp=0.0,
            outcome=StepOutcome.SUCCEEDED,
            error=None,
            proof_kind=None,
            proof_keys=None,
        ),
        StepRow(
            run=FIRST,
            action=StepAction.VALIDATE,
            asset=SALES,
            key="2024",
            started_at=sample_time(day=1, minute=7),
            ended_at=sample_time(day=1, minute=8),
            bytes_written=0,
            spend_gbp=0.0,
            outcome=StepOutcome.SUCCEEDED,
            error=None,
            proof_kind=None,
            proof_keys=None,
        ),
        StepRow(
            run=FIRST,
            action=StepAction.VALIDATE,
            asset=SALES,
            key="2025",
            started_at=sample_time(day=1, minute=8),
            ended_at=sample_time(day=1, minute=9),
            bytes_written=0,
            spend_gbp=0.0,
            outcome=StepOutcome.HELD,
            error=None,
            proof_kind=None,
            proof_keys=None,
        ),
        StepRow(
            run=FIRST,
            action=StepAction.PUBLISH,
            asset=None,
            key=None,
            started_at=sample_time(day=1, minute=9),
            ended_at=sample_time(day=1, minute=10),
            bytes_written=0,
            spend_gbp=0.0,
            outcome=StepOutcome.SUCCEEDED,
            error=None,
            proof_kind=None,
            proof_keys=None,
        ),
        StepRow(
            run=SECOND,
            action=StepAction.PREFLIGHT,
            asset=None,
            key=None,
            started_at=sample_time(day=2, minute=0),
            ended_at=sample_time(day=2, minute=1),
            bytes_written=0,
            spend_gbp=0.0,
            outcome=StepOutcome.SUCCEEDED,
            error=None,
            proof_kind=None,
            proof_keys=None,
        ),
        StepRow(
            run=SECOND,
            action=StepAction.PROBE,
            asset=RAW,
            key=None,
            started_at=sample_time(day=2, minute=1),
            ended_at=sample_time(day=2, minute=2),
            bytes_written=0,
            spend_gbp=0.0,
            outcome=StepOutcome.SUCCEEDED,
            error=None,
            proof_kind=None,
            proof_keys=None,
        ),
        StepRow(
            run=SECOND,
            action=StepAction.PLAN,
            asset=None,
            key=None,
            started_at=sample_time(day=2, minute=2),
            ended_at=sample_time(day=2, minute=3),
            bytes_written=0,
            spend_gbp=0.0,
            outcome=StepOutcome.SUCCEEDED,
            error=None,
            proof_kind=None,
            proof_keys=None,
        ),
        StepRow(
            run=SECOND,
            action=StepAction.VALIDATE,
            asset=SALES,
            key="2025",
            started_at=sample_time(day=2, minute=3),
            ended_at=sample_time(day=2, minute=4),
            bytes_written=0,
            spend_gbp=0.0,
            outcome=StepOutcome.SUCCEEDED,
            error=None,
            proof_kind=None,
            proof_keys=None,
        ),
        StepRow(
            run=SECOND,
            action=StepAction.PUBLISH,
            asset=None,
            key=None,
            started_at=sample_time(day=2, minute=4),
            ended_at=sample_time(day=2, minute=5),
            bytes_written=0,
            spend_gbp=0.0,
            outcome=StepOutcome.SUCCEEDED,
            error=None,
            proof_kind=None,
            proof_keys=None,
        ),
    ]


def _versions() -> list[VersionRow]:
    return [
        VersionRow(
            run=FIRST,
            asset=SALES,
            key="2024",
            content_hash=SALES_2024,
            data_id=DATA_2024,
            code_hash=CODE,
            config_hash=CONFIG,
            environment_hash=ENVIRONMENT,
            inputs_hash=synthetic_hash(label="inputs 2024"),
            bytes=40_000_000,
            status=VersionStatus.PUBLISHED,
        ),
        VersionRow(
            run=FIRST,
            asset=SALES,
            key="2025",
            content_hash=SALES_2025,
            data_id=DATA_2025,
            code_hash=CODE,
            config_hash=CONFIG,
            environment_hash=ENVIRONMENT,
            inputs_hash=synthetic_hash(label="inputs 2025"),
            bytes=32_000_000,
            status=VersionStatus.PUBLISHED,
        ),
    ]


def _inputs() -> list[InputRow]:
    return [
        InputRow(
            data_id=DATA_2024,
            input_asset=RAW,
            input_key="2024",
            input_content_hash=RAW_2024,
        ),
        InputRow(
            data_id=DATA_2025,
            input_asset=RAW,
            input_key="2025",
            input_content_hash=RAW_2025,
        ),
    ]


def _fetches() -> list[FetchRow]:
    return [
        FetchRow(
            run=FIRST,
            asset=RAW,
            key="2024",
            url="https://example.com/pp-2024.csv",
            final_url="https://files.example.com/pp-2024.csv",
            fetched_at=sample_time(day=1, minute=3),
            etag='"etag-2024"',
            last_modified=None,
            content_hash=RAW_2024,
            bytes=150_000_000,
            code_hash=FETCH_CODE,
        ),
        FetchRow(
            run=FIRST,
            asset=RAW,
            key="2025",
            url="https://example.com/pp-2025.csv",
            final_url="https://example.com/pp-2025.csv",
            fetched_at=sample_time(day=1, minute=4),
            etag=None,
            last_modified=sample_time(day=1, minute=0),
            content_hash=RAW_2025,
            bytes=120_000_000,
            code_hash=FETCH_CODE,
        ),
    ]


def _snapshot(
    *, run: RunId, pointers: dict[KeyRef, ContentHash]
) -> list[SnapshotEntryRow]:
    return [
        SnapshotEntryRow(run=run, asset=ref.asset, key=ref.key, content_hash=content)
        for ref, content in pointers.items()
    ]


def _snapshot_entries() -> list[SnapshotEntryRow]:
    first = {
        KeyRef(asset=RAW, key="2024"): RAW_2024,
        KeyRef(asset=RAW, key="2025"): RAW_2025,
        KeyRef(asset=SALES, key="2024"): SALES_2024,
    }
    # A snapshot names every published key, not only those its run changed
    second = {**first, KeyRef(asset=SALES, key="2025"): SALES_2025}
    return [
        *_snapshot(run=FIRST, pointers=first),
        *_snapshot(run=SECOND, pointers=second),
    ]


def _profiles() -> list[ProfileRow]:
    return [
        ProfileRow(
            content_hash=SALES_2024,
            column_name="price",
            statistic="mean",
            category=None,
            value=412_000.0,
        ),
        ProfileRow(
            content_hash=SALES_2024,
            column_name="price",
            statistic="kurtosis",
            category=None,
            value=96.0,
        ),
        ProfileRow(
            content_hash=SALES_2024,
            column_name="property_type",
            statistic="share",
            category="D",
            value=0.24,
        ),
        ProfileRow(
            content_hash=SALES_2024,
            column_name="secondary_addressable_object_name",
            statistic="mean_length",
            category=None,
            value=None,
        ),
        ProfileRow(
            content_hash=SALES_2025,
            column_name="price",
            statistic="mean",
            category=None,
            value=418_000.0,
        ),
        ProfileRow(
            content_hash=SALES_2025,
            column_name="price",
            statistic="kurtosis",
            category=None,
            value=412.5,
        ),
        ProfileRow(
            content_hash=SALES_2025,
            column_name="property_type",
            statistic="share",
            category="D",
            value=0.23,
        ),
    ]


def _held_check(*, run: RunId) -> CheckRow:
    # Fails in both runs: re-judged from the stored profile, a waiver releases it
    return CheckRow(
        run=run,
        asset=SALES,
        key="2025",
        content_hash=SALES_2025,
        validator=ValidatorName.ROW_COUNT_BOUNDS,
        column_name=None,
        passed=False,
        measured="410000",
        expected="between 500000 and 2000000 rows",
    )


def _checks() -> list[CheckRow]:
    return [
        CheckRow(
            run=FIRST,
            asset=SALES,
            key="2024",
            content_hash=SALES_2024,
            validator=ValidatorName.ROW_COUNT_BOUNDS,
            column_name=None,
            passed=True,
            measured="900000",
            expected="between 500000 and 2000000 rows",
        ),
        _held_check(run=FIRST),
        _held_check(run=SECOND),
    ]


def _waivers() -> list[WaiverRow]:
    return [
        WaiverRow(
            run=SECOND,
            asset=SALES,
            key="2025",
            content_hash=SALES_2025,
            validator=ValidatorName.ROW_COUNT_BOUNDS,
            column_name=None,
            measured="410000",
            reason="2025 is not over, so its key holds only part of a year",
        ),
    ]


def _probes() -> list[ProbeRow]:
    # The second run asks after what the first published: 2024 is as fetched,
    # and 2025's source could not be asked
    return [
        ProbeRow(
            run=SECOND,
            asset=RAW,
            key="2024",
            probed_at=sample_time(day=2, minute=1),
            outcome=ProbeOutcome.UNCHANGED,
            url="https://example.com/pp-2024.csv",
            etag='"etag-2024"',
            last_modified=None,
            size=150_000_000,
            reason=None,
        ),
        ProbeRow(
            run=SECOND,
            asset=RAW,
            key="2025",
            probed_at=sample_time(day=2, minute=1),
            outcome=ProbeOutcome.FAILED,
            url=None,
            etag=None,
            last_modified=None,
            size=None,
            reason="the source could not be asked whether it changed, so it is "
            "fetched again: example.com answered 503",
        ),
    ]


def sample_rows() -> dict[Table, list[Row]]:
    # The first run holds 2025 on a check; a waiver releases it in the second
    return {
        Table.RUNS: [*_runs()],
        Table.STEPS: [*_steps()],
        Table.VERSIONS: [*_versions()],
        Table.INPUTS: [*_inputs()],
        Table.FETCHES: [*_fetches()],
        Table.SNAPSHOT_ENTRIES: [*_snapshot_entries()],
        Table.PROFILES: [*_profiles()],
        Table.CHECKS: [*_checks()],
        Table.WAIVERS: [*_waivers()],
        Table.PROBES: [*_probes()],
    }


def sample_tables() -> dict[Table, pl.DataFrame]:
    return {
        table: to_frame(row_type=ROWS[table], rows=rows)
        for table, rows in sample_rows().items()
    }


def written_before(*, path: Path) -> None:
    # Rewrites an export as though written before most of each fixed list was
    # added: each list holds only the values its rows use, in reverse, so a
    # reader that matched lists by position would misread every row. An
    # export is made read-only, so it is opened up to be written over
    path.chmod(0o700)
    for table in Table:
        file = path / f"{table}.parquet"
        frame = pl.read_parquet(file)
        older = [
            pl.col(name).cast(
                pl.Enum(
                    sorted(
                        frame[name].drop_nulls().unique().cast(pl.String), reverse=True
                    )
                )
            )
            for name, dtype in frame.schema.items()
            if isinstance(dtype, pl.Enum)
        ]
        file.chmod(0o600)
        frame.with_columns(older).write_parquet(file)

from typing import TYPE_CHECKING

import polars as pl

from fryer.core.frozen import FrozenModel
from fryer.store.ledger_export import (
    CheckRow,
    FetchRow,
    InputRow,
    LedgerExportError,
    ProbeRow,
    ProfileRow,
    Row,
    RunRow,
    SnapshotEntryRow,
    StepRow,
    Table,
    VersionRow,
    WaiverRow,
    current_export,
    scan_export,
)

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping
    from pathlib import Path

    from fryer.core.ids import ContentHash


class Exported(FrozenModel):
    # What a reader knows of the ledger: its newest export, in the order the
    # rows were recorded. A run killed part way exported nothing of its own
    runs: tuple[RunRow, ...]
    steps: tuple[StepRow, ...]
    versions: tuple[VersionRow, ...]
    inputs: tuple[InputRow, ...]
    fetches: tuple[FetchRow, ...]
    snapshot_entries: tuple[SnapshotEntryRow, ...]
    checks: tuple[CheckRow, ...]
    waivers: tuple[WaiverRow, ...]
    # Empty in an export written before the ledger kept them (step 8.7b)
    probes: tuple[ProbeRow, ...]


NOTHING = Exported(
    runs=(),
    steps=(),
    versions=(),
    inputs=(),
    fetches=(),
    snapshot_entries=(),
    checks=(),
    waivers=(),
    probes=(),
)


def exported(*, root: Path) -> Exported:
    # root is an access class's tree. Read as any reader reads it, never from
    # the database, which is the service account's alone
    try:
        path = current_export(root=root)
    except LedgerExportError:
        # A space no run has finished in yet
        return NOTHING
    frames = scan_export(path=path)
    return Exported(
        runs=_rows(frames=frames, table=Table.RUNS, row_type=RunRow),
        steps=_rows(frames=frames, table=Table.STEPS, row_type=StepRow),
        versions=_rows(frames=frames, table=Table.VERSIONS, row_type=VersionRow),
        inputs=_rows(frames=frames, table=Table.INPUTS, row_type=InputRow),
        fetches=_rows(frames=frames, table=Table.FETCHES, row_type=FetchRow),
        snapshot_entries=_rows(
            frames=frames, table=Table.SNAPSHOT_ENTRIES, row_type=SnapshotEntryRow
        ),
        checks=_rows(frames=frames, table=Table.CHECKS, row_type=CheckRow),
        waivers=_rows(frames=frames, table=Table.WAIVERS, row_type=WaiverRow),
        probes=_rows(frames=frames, table=Table.PROBES, row_type=ProbeRow),
    )


def exported_profiles(
    *, root: Path, contents: Collection[ContentHash]
) -> tuple[ProfileRow, ...]:
    # Left out of Exported, as every key's profile is many rows, so only those
    # of the contents asked for are read. A profile is of content, whichever
    # run built it, so an export swapped in since exported was read gives the
    # same profile of the same content
    try:
        path = current_export(root=root)
    except LedgerExportError:
        return ()
    profiles = scan_export(path=path)[Table.PROFILES].filter(
        pl.col("content_hash").is_in(sorted(contents))
    )
    return tuple(
        ProfileRow.model_validate(row)
        for row in profiles.collect().iter_rows(named=True)
    )


def _rows[R: Row](
    *, frames: Mapping[Table, pl.LazyFrame], table: Table, row_type: type[R]
) -> tuple[R, ...]:
    return tuple(
        row_type.model_validate(row)
        for row in frames[table].collect().iter_rows(named=True)
    )

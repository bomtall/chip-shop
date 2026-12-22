import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.core.data_id import DataIdParts, data_id, inputs_hash
from fryer.core.declaration import RAW_PREFIX, AssetName, Key
from fryer.core.keys import expected_keys
from fryer.core.settings import Env
from fryer.fetch import http_file
from fryer.fetch.errors import FetchError
from fryer.run.build import build_key
from fryer.run.code import code_hashes, source_of, table_of
from fryer.run.lock import write_lock
from fryer.run.output import Built, Failed, KeyResult, KeyState, RunOutput, Skipped
from fryer.run.planner import Holdings, plan
from fryer.run.run_id import new_run_id
from fryer.store.disk import DiskStore
from fryer.store.fetch_record import record_fetch
from fryer.store.interface import KeyRef, StoreError
from fryer.store.ledger import Ledger
from fryer.store.ledger_export import (
    FetchRow,
    InputRow,
    Row,
    RunOutcome,
    RunRow,
    SnapshotEntryRow,
    StepAction,
    StepOutcome,
    StepRow,
    VersionRow,
    VersionStatus,
)
from fryer.store.lookup import ACCESS_CLASS

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from datetime import datetime

    from fryer.core.clock import Clock
    from fryer.core.graph import Graph
    from fryer.core.ids import ContentHash, DataId, RunId
    from fryer.core.keys import ExpectedKey
    from fryer.core.settings import Settings
    from fryer.fetch.client import HttpClient
    from fryer.run.code import Code, CodeHashes

# Beside the access class trees, private to the service account
LEDGER = "ledger"
# What a build fails with when a source does not read as declared; anything
# else is a fault in fryer, and ends the run
BUILD_ERRORS = (CleanError, pl.exceptions.PolarsError, StoreError)
# A key reading one of these this run is skipped, not built
NOT_THERE = frozenset({StepOutcome.FAILED, StepOutcome.SKIPPED})


class RunError(Exception):
    pass


@dataclass(frozen=True, kw_only=True)
class _Ended:
    # How a step ended, for its row in the ledger
    outcome: StepOutcome
    bytes_written: int
    error: str | None


SKIPPED = _Ended(outcome=StepOutcome.SKIPPED, bytes_written=0, error=None)


def _succeeded(*, bytes_written: int) -> _Ended:
    return _Ended(
        outcome=StepOutcome.SUCCEEDED, bytes_written=bytes_written, error=None
    )


def run(
    *, settings: Settings, graph: Graph, clock: Clock, client: HttpClient, code: Code
) -> RunOutput:
    # Plan, fetch, build and publish, under the single-writer lock. Only keys
    # never built are worked on: stale, failed and unavailable keys wait for
    # the steps that bring promotion, retries and probing
    location = _location(settings=settings, code=code)
    with write_lock(location=location):
        store = DiskStore(location=location)
        # Only the lock's holder may: any other write may be in progress
        store.sweep()
        tmp = location / ACCESS_CLASS / "tmp"
        tmp.mkdir(parents=True, exist_ok=True)
        started = clock.now()
        # In tmp/, on the store's file system, and swept if the run is killed
        with tempfile.TemporaryDirectory(dir=tmp) as work:
            return _Run(
                run=new_run_id(started_at=started),
                store=store,
                ledger=Ledger(folder=location / LEDGER),
                graph=graph,
                clock=clock,
                client=client,
                work=Path(work),
            ).go(started=started, location=location, code=code)


def _location(*, settings: Settings, code: Code) -> Path:
    if settings.path_write is None:
        msg = "a run writes, so it needs FRYER_PATH_WRITE"
        raise RunError(msg)
    if settings.env == Env.PROD and code.git_dirty:
        msg = "a production run is built from committed code only"
        raise RunError(msg)
    return settings.path_write


@dataclass(kw_only=True)
class _Run:
    # One run's work, recorded in the ledger as each step finishes
    run: RunId
    store: DiskStore
    ledger: Ledger
    graph: Graph
    clock: Clock
    client: HttpClient
    work: Path
    _results: list[KeyResult] = field(default_factory=list, init=False)
    _outcomes: dict[KeyRef, StepOutcome] = field(default_factory=dict, init=False)
    _pointers: dict[KeyRef, ContentHash] = field(default_factory=dict, init=False)
    # What earlier runs saved, read once the run has begun, so a key one saved
    # but never published is taken up, not fetched or built again
    _versions: tuple[VersionRow, ...] = field(default=(), init=False)
    _fetches: tuple[FetchRow, ...] = field(default=(), init=False)

    def go(self, *, started: datetime, location: Path, code: Code) -> RunOutput:
        # Listed and hashed before anything is recorded, so a graph the runner
        # cannot run is refused with nothing written
        expected = expected_keys(graph=self.graph, clock=self.clock, discovered={})
        hashes = code_hashes(graph=self.graph, code=code, assets=expected)
        begun = RunRow(
            run=self.run,
            started_at=started,
            ended_at=None,
            git_sha=code.git_sha,
            git_dirty=code.git_dirty,
            image_digest=code.image_digest,
            # Until it ends, so a run killed part way says so
            outcome=RunOutcome.INTERRUPTED,
        )
        self.ledger.record(rows=[begun])
        self._finish_publishes()
        self._versions = self.ledger.read(row_type=VersionRow)
        self._fetches = self.ledger.read(row_type=FetchRow)
        snapshot = self.store.snapshot(at=None)
        reads = {
            KeyRef(asset=asset, key=each.key): each
            for asset, keys in expected.items()
            for each in keys
        }
        for ref in self._plan(expected=expected, hashes=hashes, snapshot=snapshot):
            self._work_on(
                ref=ref, expected=reads[ref], hashes=hashes, snapshot=snapshot
            )
        self._publish()
        failed = any(isinstance(result, Failed) for result in self._results)
        ended = RunRow.model_validate(
            {
                **begun.model_dump(),
                "ended_at": self.clock.now(),
                "outcome": RunOutcome.FAILED if failed else RunOutcome.SUCCEEDED,
            }
        )
        self.ledger.end_run(run=ended)
        self.ledger.export(root=location / ACCESS_CLASS, run=self.run)
        return RunOutput(run=ended, results=tuple(self._results))

    def _finish_publishes(self) -> None:
        # A run killed after it swapped current, but before the ledger recorded
        # that, left a snapshot readers see and the ledger does not know of
        recorded = {entry.run for entry in self.ledger.read(row_type=SnapshotEntryRow)}
        for each in self.ledger.read(row_type=RunRow):
            if (
                each.outcome == RunOutcome.INTERRUPTED
                and each.run not in recorded
                and self.store.published(run=each.run)
            ):
                self._record_published(run=each.run, rows=[])

    def _plan(
        self,
        *,
        expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
        hashes: CodeHashes,
        snapshot: Mapping[KeyRef, ContentHash],
    ) -> list[KeyRef]:
        started = self.clock.now()
        planned = plan(
            planned_at=started,
            expected=expected,
            hashes=hashes.tables,
            holdings=Holdings(
                snapshot=dict(snapshot),
                versions=self._versions,
                steps=self.ledger.read(row_type=StepRow),
            ),
            # Nothing is probed yet, so every key counts as offered
            unoffered=frozenset(),
        )
        step = self._step(
            action=StepAction.PLAN,
            ref=None,
            started=started,
            ended=_succeeded(bytes_written=0),
        )
        self.ledger.record(rows=[step])
        return [
            KeyRef(asset=each.asset, key=each.key)
            for each in planned.keys
            if each.state == KeyState.MISSING
        ]

    def _work_on(
        self,
        *,
        ref: KeyRef,
        expected: ExpectedKey,
        hashes: CodeHashes,
        snapshot: Mapping[KeyRef, ContentHash],
    ) -> None:
        if ref.asset.startswith(RAW_PREFIX):
            code_hash = hashes.fetches[ref.asset]
            fetched = self._kept(
                contents=[
                    each.content_hash
                    for each in self._fetches
                    if _ref(row=each) == ref and each.code_hash == code_hash
                ]
            )
            if fetched is None:
                self._fetch(ref=ref, code_hash=code_hash)
            else:
                self._done(ref=ref, content=fetched)
            return
        inputs = [
            KeyRef(asset=asset, key=key)
            for asset, keys in expected.reads.items()
            for key in keys
        ]
        if any(self._outcomes.get(each) in NOT_THERE for each in inputs):
            self._skip(ref=ref)
            return
        held = {**snapshot, **self._pointers}
        # An input left alone this run, in a state a later step works on,
        # leaves what reads it alone too
        if not all(each in held for each in inputs):
            return
        reads = {
            asset: {key: held[KeyRef(asset=asset, key=key)] for key in keys}
            for asset, keys in expected.reads.items()
        }
        parts = DataIdParts(
            **hashes.tables[ref.asset].model_dump(),
            inputs_hash=inputs_hash(inputs=reads),
        )
        built = data_id(parts=parts)
        saved = self._kept(
            contents=[
                each.content_hash
                for each in self._versions
                if _ref(row=each) == ref
                and each.data_id == built
                and each.status == VersionStatus.PENDING
            ]
        )
        if saved is not None:
            self._done(ref=ref, content=saved)
            return
        self._build(
            ref=ref,
            reads=reads,
            parts=parts,
            built=built,
            # A config-driven table reads its own source's raw, key for key
            raw=held[KeyRef(asset=f"{RAW_PREFIX}{ref.asset}", key=ref.key)],
        )

    def _kept(self, *, contents: Sequence[ContentHash]) -> ContentHash | None:
        # The newest an earlier run saved that the store still holds
        return next(
            (each for each in reversed(contents) if self.store.holds(content=each)),
            None,
        )

    def _fetch(self, *, ref: KeyRef, code_hash: str) -> None:
        declaration = self.graph.declarations[ref.asset.removeprefix(RAW_PREFIX)]
        started = self.clock.now()
        try:
            download = http_file.fetch(
                client=self.client,
                source=source_of(declaration=declaration),
                key=ref.key,
                into=self.work,
            )
        except FetchError as error:
            self._fail(ref=ref, action=StepAction.FETCH, started=started, error=error)
            return
        try:
            fetched = record_fetch(
                store=self.store,
                run=self.run,
                ref=ref,
                download=download,
                code_hash=code_hash,
            )
        finally:
            # Kept by its bytes, or not at all
            download.path.unlink()
        step = self._step(
            action=StepAction.FETCH,
            ref=ref,
            started=started,
            ended=_succeeded(bytes_written=fetched.bytes),
        )
        self.ledger.record(rows=[fetched, step])
        self._done(ref=ref, content=fetched.content_hash)

    def _build(
        self,
        *,
        ref: KeyRef,
        reads: Mapping[AssetName, Mapping[Key, ContentHash]],
        parts: DataIdParts,
        built: DataId,
        raw: ContentHash,
    ) -> None:
        table = table_of(declaration=self.graph.declarations[ref.asset])
        started = self.clock.now()
        try:
            content = build_key(store=self.store, table=table, raw=raw, work=self.work)
        except BUILD_ERRORS as error:
            self._fail(ref=ref, action=StepAction.BUILD, started=started, error=error)
            return
        size = self.store.size(content=content)
        step = self._step(
            action=StepAction.BUILD,
            ref=ref,
            started=started,
            ended=_succeeded(bytes_written=size),
        )
        version = VersionRow(
            run=self.run,
            asset=ref.asset,
            key=ref.key,
            content_hash=content,
            data_id=built,
            **parts.model_dump(),
            bytes=size,
            # Published with the rest of the run, or taken up by the next
            status=VersionStatus.PENDING,
        )
        inputs = [
            InputRow(
                data_id=built,
                input_asset=asset,
                input_key=key,
                input_content_hash=read,
            )
            for asset, keys in reads.items()
            for key, read in keys.items()
        ]
        # Saved as soon as it is built, so a run killed later loses none of it
        self.ledger.record(rows=[version, *inputs, step])
        self._done(ref=ref, content=content)

    def _publish(self) -> None:
        # Nothing new, nothing published: readers stay on the snapshot they have
        if not self._pointers:
            return
        started = self.clock.now()
        self.store.publish(run=self.run, pointers=self._pointers)
        step = self._step(
            action=StepAction.PUBLISH,
            ref=None,
            started=started,
            ended=_succeeded(bytes_written=0),
        )
        self._record_published(run=self.run, rows=[step])

    def _record_published(self, *, run: RunId, rows: Sequence[Row]) -> None:
        # Read back from the manifest, so the entries are what readers see:
        # every published key, not only the run's, nor only the graph's
        snapshot = self.store.snapshot(at=run)
        entries = [
            SnapshotEntryRow(run=run, asset=ref.asset, key=ref.key, content_hash=held)
            for ref, held in snapshot.items()
        ]
        pending = [
            version
            for version in self.ledger.read(row_type=VersionRow)
            if version.status == VersionStatus.PENDING
            and snapshot.get(_ref(row=version)) == version.content_hash
        ]
        self.ledger.record_published(rows=[*entries, *rows], versions=pending)

    def _done(self, *, ref: KeyRef, content: ContentHash) -> None:
        self._outcomes[ref] = StepOutcome.SUCCEEDED
        self._pointers[ref] = content
        self._results.append(
            Built(
                asset=ref.asset,
                key=ref.key,
                outcome=StepOutcome.SUCCEEDED,
                content_hash=content,
            )
        )

    def _fail(
        self, *, ref: KeyRef, action: StepAction, started: datetime, error: Exception
    ) -> None:
        self._outcomes[ref] = StepOutcome.FAILED
        reason = str(error)
        step = self._step(
            action=action,
            ref=ref,
            started=started,
            ended=_Ended(outcome=StepOutcome.FAILED, bytes_written=0, error=reason),
        )
        self.ledger.record(rows=[step])
        self._results.append(
            Failed(
                asset=ref.asset, key=ref.key, outcome=StepOutcome.FAILED, error=reason
            )
        )

    def _skip(self, *, ref: KeyRef) -> None:
        self._outcomes[ref] = StepOutcome.SKIPPED
        step = self._step(
            action=StepAction.BUILD, ref=ref, started=self.clock.now(), ended=SKIPPED
        )
        self.ledger.record(rows=[step])
        self._results.append(
            Skipped(asset=ref.asset, key=ref.key, outcome=StepOutcome.SKIPPED)
        )

    def _step(
        self,
        *,
        action: StepAction,
        ref: KeyRef | None,
        started: datetime,
        ended: _Ended,
    ) -> StepRow:
        return StepRow(
            run=self.run,
            action=action,
            asset=None if ref is None else ref.asset,
            key=None if ref is None else ref.key,
            started_at=started,
            ended_at=self.clock.now(),
            bytes_written=ended.bytes_written,
            # Nothing here is paid for
            spend_gbp=0.0,
            outcome=ended.outcome,
            error=ended.error,
        )


def _ref(*, row: VersionRow | FetchRow) -> KeyRef:
    return KeyRef(asset=row.asset, key=row.key)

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
from fryer.run.attempts import failed_attempts
from fryer.run.build import build_key
from fryer.run.code import code_hashes, source_of, table_of
from fryer.run.judge import StoredProfiles, baseline_of, judge_key, profile_key
from fryer.run.lock import write_lock
from fryer.run.next_plan import next_plan
from fryer.run.outcome import run_outcome
from fryer.run.output import (
    Built,
    Failed,
    Held,
    KeyResult,
    RunOutput,
    Skipped,
)
from fryer.run.planner import Holdings
from fryer.run.quarantine import judge_download
from fryer.run.run_id import new_run_id
from fryer.store.disk import DiskStore
from fryer.store.fetch_record import record_fetch
from fryer.store.interface import KeyRef, StoreError
from fryer.store.ledger import Ledger
from fryer.store.ledger_export import (
    CheckRow,
    FetchRow,
    InputRow,
    ProfileRow,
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
from fryer.validate.profile import ProfileError
from fryer.validate.profile_rows import profile_rows
from fryer.validate.validator import Subject

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence
    from datetime import datetime

    from fryer.core.clock import Clock
    from fryer.core.graph import Graph
    from fryer.core.ids import ContentHash, DataId, RunId
    from fryer.core.keys import ExpectedKey
    from fryer.core.settings import Settings
    from fryer.fetch.client import HttpClient
    from fryer.run.budget import Budget
    from fryer.run.code import Code, CodeHashes
    from fryer.run.judgement import Judgement

# Beside the access class trees, private to the service account
LEDGER = "ledger"
# What a build fails with when a source does not read as declared; anything
# else is a fault in fryer, and ends the run
BUILD_ERRORS = (CleanError, pl.exceptions.PolarsError, StoreError)
# A key reading one of these this run is skipped, not built: a held key's
# readers keep their last good version, as it does
NOT_THERE = frozenset({StepOutcome.FAILED, StepOutcome.HELD, StepOutcome.SKIPPED})


class RunError(Exception):
    pass


def blocked(
    *, inputs: Iterable[KeyRef], outcomes: Mapping[KeyRef, StepOutcome]
) -> bool:
    # Whether a key reads one that is not there this run, and so is skipped:
    # what reads a skipped key is skipped too, so a failure reaches every
    # descendant, at any depth, and nothing else
    return any(outcomes.get(each) in NOT_THERE for each in inputs)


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


def run(  # noqa: PLR0913 - each is worked out once, by the caller
    *,
    settings: Settings,
    graph: Graph,
    clock: Clock,
    client: HttpClient,
    code: Code,
    budget: Budget,
) -> RunOutput:
    # Plan, fetch, build, judge and publish, under the single-writer lock, as
    # much as the budget allows. Keys never built are worked on, and failed ones
    # once their backoff has passed; stale and unavailable keys wait for the
    # steps that bring promotion and probing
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
                budget=budget,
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
    budget: Budget
    _results: list[KeyResult] = field(default_factory=list, init=False)
    _outcomes: dict[KeyRef, StepOutcome] = field(default_factory=dict, init=False)
    _pointers: dict[KeyRef, ContentHash] = field(default_factory=dict, init=False)
    # What earlier runs saved, read once the run has begun, so a key one saved
    # but never published is taken up, not fetched or built again
    _versions: tuple[VersionRow, ...] = field(default=(), init=False)
    _fetches: tuple[FetchRow, ...] = field(default=(), init=False)
    _checks: tuple[CheckRow, ...] = field(default=(), init=False)
    # What readers see as the run begins, and the order of each asset's keys
    _snapshot: Mapping[KeyRef, ContentHash] = field(default_factory=dict, init=False)
    _order: dict[AssetName, tuple[Key, ...]] = field(default_factory=dict, init=False)
    _profiles: StoredProfiles = field(default_factory=StoredProfiles, init=False)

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
        self._checks = self.ledger.read(row_type=CheckRow)
        self._profiles.add(rows=self.ledger.read(row_type=ProfileRow))
        self._snapshot = self.store.snapshot(at=None)
        self._order = {
            asset: tuple(each.key for each in keys) for asset, keys in expected.items()
        }
        reads = {
            KeyRef(asset=asset, key=each.key): each
            for asset, keys in expected.items()
            for each in keys
        }
        for ref in self._plan(expected=expected, hashes=hashes):
            self._work_on(ref=ref, expected=reads[ref], hashes=hashes)
        self._publish()
        standing = failed_attempts(steps=self.ledger.read(row_type=StepRow))
        ended = RunRow.model_validate(
            {
                **begun.model_dump(),
                "ended_at": self.clock.now(),
                # A key the graph no longer expects is nothing to report
                "outcome": run_outcome(
                    standing=[step for ref, step in standing.items() if ref in reads]
                ),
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
    ) -> list[KeyRef]:
        started = self.clock.now()
        planned = next_plan(
            planned_at=started,
            expected=expected,
            hashes=hashes,
            holdings=Holdings(
                snapshot=dict(self._snapshot),
                versions=self._versions,
                steps=self.ledger.read(row_type=StepRow),
            ),
            budget=self.budget,
        )
        step = self._step(
            action=StepAction.PLAN,
            ref=None,
            started=started,
            ended=_succeeded(bytes_written=0),
        )
        self.ledger.record(rows=[step])
        return list(planned.taken)

    def _work_on(
        self, *, ref: KeyRef, expected: ExpectedKey, hashes: CodeHashes
    ) -> None:
        if ref.asset.startswith(RAW_PREFIX):
            code_hash = hashes.fetches[ref.asset]
            fetched = self._kept(
                contents=[
                    each.content_hash
                    for each in self._fetches
                    if _ref(row=each) == ref
                    and each.code_hash == code_hash
                    and self._cleared(fetch=each)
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
        if blocked(inputs=inputs, outcomes=self._outcomes):
            self._skip(ref=ref)
            return
        held = self._seen()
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

    def _seen(self) -> dict[KeyRef, ContentHash]:
        # What readers will see once the run publishes what it has made so far
        return {**self._snapshot, **self._pointers}

    def _cleared(self, *, fetch: FetchRow) -> bool:
        # A download is taken up only if the run that fetched it judged it and
        # found nothing wrong: a quarantined one is never built from
        checks = [
            check.passed
            for check in self._checks
            if check.run == fetch.run
            and _ref(row=check) == _ref(row=fetch)
            and check.content_hash == fetch.content_hash
        ]
        return bool(checks) and all(checks)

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
            self._fail(
                ref=ref,
                action=StepAction.FETCH,
                started=started,
                error=error,
                rows=(),
            )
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
        judged_at = self.clock.now()
        judgement = judge_download(
            declaration=declaration,
            store=self.store,
            fetch=fetched,
            published=self._snapshot.get(ref),
        )
        # With its checks, so a download is never taken up unjudged
        self.ledger.record(
            rows=[fetched, step, *self._judged(judgement=judgement, at=judged_at)]
        )
        self._decided(judgement=judgement)

    def _build(
        self,
        *,
        ref: KeyRef,
        reads: Mapping[AssetName, Mapping[Key, ContentHash]],
        parts: DataIdParts,
        built: DataId,
        raw: ContentHash,
    ) -> None:
        declaration = self.graph.declarations[ref.asset]
        table = table_of(declaration=declaration)
        started = self.clock.now()
        try:
            content = build_key(store=self.store, table=table, raw=raw, work=self.work)
        except BUILD_ERRORS as error:
            self._fail(
                ref=ref,
                action=StepAction.BUILD,
                started=started,
                error=error,
                rows=(),
            )
            return
        size = self.store.size(content=content)
        built_step = self._step(
            action=StepAction.BUILD,
            ref=ref,
            started=started,
            ended=_succeeded(bytes_written=size),
        )
        profiled_at = self.clock.now()
        try:
            # A profile describes content, whichever run built it, so it is
            # kept once, and content profiled before is judged by the profile
            # kept: the streaming engine need not give equal floats twice, and
            # the checks recorded must agree with the profile re-judged (5.8)
            profile = self._profiles.get(content=content)
            kept: tuple[ProfileRow, ...] = ()
            if profile is None:
                profile = profile_key(store=self.store, table=table, content=content)
                kept = profile_rows(content=content, profile=profile)
        except ProfileError as error:
            # With the build step, so a key is never on record as built and
            # neither failed nor judged
            self._fail(
                ref=ref,
                action=StepAction.PROFILE,
                started=profiled_at,
                error=error,
                rows=[built_step],
            )
            return
        self._profiles.add(rows=kept)
        profile_step = self._step(
            action=StepAction.PROFILE,
            ref=ref,
            started=profiled_at,
            ended=_succeeded(bytes_written=0),
        )
        judged_at = self.clock.now()
        try:
            baseline = baseline_of(
                ref=ref,
                order=self._order[ref.asset],
                previous=self._snapshot.get(ref),
                seen=self._seen(),
                profiles=self._profiles,
            )
        except ProfileError as error:
            # A stored profile that does not read back fails the keys judged
            # against it, not the run, and is not left out, which would judge
            # them by less than their checks say
            self._fail(
                ref=ref,
                action=StepAction.VALIDATE,
                started=judged_at,
                error=error,
                rows=[built_step, *kept, profile_step],
            )
            return
        judgement = judge_key(
            table=table,
            keys=declaration.keys,
            subject=Subject(
                asset=ref.asset,
                key=ref.key,
                data=self.store.scan_object(content=content),
                profile=profile,
                baseline=baseline,
                judged_at=judged_at,
            ),
            content=content,
        )
        version = VersionRow(
            run=self.run,
            asset=ref.asset,
            key=ref.key,
            content_hash=content,
            data_id=built,
            **parts.model_dump(),
            bytes=size,
            # Published with the rest of the run, or taken up by the next; a
            # held one is kept unpublished, to be inspected or waived
            status=(
                VersionStatus.HELD if judgement.failed() else VersionStatus.PENDING
            ),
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
        # Saved together as soon as it is judged, so a run killed later loses
        # none of it, and no version is taken up unjudged
        self.ledger.record(
            rows=[
                version,
                *inputs,
                built_step,
                *kept,
                profile_step,
                *self._judged(judgement=judgement, at=judged_at),
            ]
        )
        self._decided(judgement=judgement)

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

    def _judged(self, *, judgement: Judgement, at: datetime) -> list[Row]:
        # The step starts when the key is judged, so re-judging it from its
        # stored profile later judges it at the same time
        step = self._step(
            action=StepAction.VALIDATE,
            ref=judgement.ref,
            started=at,
            ended=_Ended(outcome=judgement.outcome(), bytes_written=0, error=None),
        )
        return [*judgement.check_rows(run=self.run), step]

    def _decided(self, *, judgement: Judgement) -> None:
        result = judgement.result()
        if isinstance(result, Held):
            # Readers keep what they see, and what reads it is skipped
            self._outcomes[judgement.ref] = StepOutcome.HELD
            self._results.append(result)
            return
        self._done(ref=judgement.ref, content=judgement.content_hash)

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
        self,
        *,
        ref: KeyRef,
        action: StepAction,
        started: datetime,
        error: Exception,
        rows: Sequence[Row],
    ) -> None:
        self._outcomes[ref] = StepOutcome.FAILED
        reason = str(error)
        step = self._step(
            action=action,
            ref=ref,
            started=started,
            ended=_Ended(outcome=StepOutcome.FAILED, bytes_written=0, error=reason),
        )
        # With what the key did before it failed, in one transaction
        self.ledger.record(rows=[*rows, step])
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


def _ref(*, row: VersionRow | FetchRow | CheckRow) -> KeyRef:
    return KeyRef(asset=row.asset, key=row.key)

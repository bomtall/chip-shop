import tempfile
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.core.data_id import DataIdParts, data_id, inputs_hash
from fryer.core.declaration import RAW_PREFIX, AssetName, Key
from fryer.core.keys import expected_keys
from fryer.core.settings import Env
from fryer.core.zip_members import MembersError
from fryer.fetch.errors import FetchError
from fryer.run.attempts import failed_attempts
from fryer.run.awaiting import current_data_ids
from fryer.run.build import build_key
from fryer.run.cleared import cleared
from fryer.run.code import (
    code_hashes,
    derived_build,
    pattern_of,
    source_of,
    table_of,
)
from fryer.run.comparison import comparisons
from fryer.run.declared import undeclared
from fryer.run.derived import derive_key, input_frames
from fryer.run.discovery import discovered_keys, list_keys, listed_urls, located
from fryer.run.headroom import require_headroom
from fryer.run.judge import StoredProfiles, baseline_of, judge_key, profile_key
from fryer.run.judgement import Judgement
from fryer.run.lock import write_lock
from fryer.run.logic import logic_changed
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
from fryer.run.probing import Probes, probe_held, unchanged
from fryer.run.promotion import Move, decided, held_assets, ready
from fryer.run.proof import IN_FULL, aliased_unrebuilt, proofs, trusted
from fryer.run.published import publish_record
from fryer.run.quarantine import judge_download
from fryer.run.release import held_version, judged_again, stored_judgement
from fryer.run.run_id import new_run_id
from fryer.run.withdrawn import record_rollback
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
from fryer.validate.attached import table_validators
from fryer.validate.profile import ProfileError
from fryer.validate.profile_rows import profile_rows
from fryer.validate.rejudge import Verdict, rejudge
from fryer.validate.validator import NO_INPUTS, Subject

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence
    from datetime import datetime

    from fryer.core.clock import Clock
    from fryer.core.declaration import Declaration, ProofLevel, Table
    from fryer.core.graph import Graph
    from fryer.core.ids import ContentHash, DataId, RunId
    from fryer.core.keys import ExpectedKey
    from fryer.core.settings import Settings
    from fryer.fetch.client import HttpClient
    from fryer.run.budget import Budget
    from fryer.run.code import Code, CodeHashes
    from fryer.run.declared import Goldens
    from fryer.run.discovery import Listed
    from fryer.run.headroom import FreeSpace
    from fryer.run.key_filter import KeyFilter
    from fryer.run.planner import AssetHashes
    from fryer.run.promotion import Promotion
    from fryer.validate.validator import Baseline, Check, Finding
    from fryer.validate.waiver import Waiver

# Beside the access class trees, private to the service account
LEDGER = "ledger"
# What a build fails with when a source does not read as declared; anything
# else is a fault in fryer, and ends the run
BUILD_ERRORS = (CleanError, MembersError, pl.exceptions.PolarsError, StoreError)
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


@dataclass(frozen=True, kw_only=True)
class _Building:
    # What a table key is built from, and so the data id it is built as
    reads: Mapping[AssetName, Mapping[Key, ContentHash]]
    parts: DataIdParts
    built: DataId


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
    waivers: Sequence[Waiver],
    asked: KeyFilter,
    goldens: Goldens,
    free_space: FreeSpace,
) -> RunOutput:
    # Plan, fetch, build, judge and publish, under the single-writer lock, as
    # much as the budget allows of the keys asked for. Keys never built are
    # worked on, and failed ones once their backoff has passed, and raw whose
    # source changed, with what reads it; other stale keys are rebuilt as
    # unpublished objects, for promotion to compare with what readers see, who
    # see no change, and unavailable keys wait for sources to be asked what
    # they offer. Held keys asked for are judged again first, with today's
    # validators and waivers, so one released is published with no rebuild.
    # Then promotion decides for each asset whose rebuild is done, reading
    # goldens for what was declared
    location = _location(settings=settings, code=code)
    minimum = settings.min_free_bytes
    with write_lock(location=location):
        store = DiskStore(location=location)
        # Only the lock's holder may: any other write may be in progress
        store.sweep()
        # After the sweep, so what a killed run left is not counted against
        # this one, and before the ledger, so a refused run records nothing
        require_headroom(location=location, minimum=minimum, free_space=free_space)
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
                waivers=tuple(waivers),
                asked=asked,
                goldens=goldens,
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
    waivers: tuple[Waiver, ...]
    asked: KeyFilter
    goldens: Goldens
    # By key, so a key promotion published and built again the same run, from
    # raw that moved since its rebuild, is reported as it last ended
    _results: dict[KeyRef, KeyResult] = field(default_factory=dict, init=False)
    _outcomes: dict[KeyRef, StepOutcome] = field(default_factory=dict, init=False)
    _pointers: dict[KeyRef, ContentHash] = field(default_factory=dict, init=False)
    # Keys rebuilt to be compared with what readers see, which they keep, and
    # new keys of an asset whose logic changed: no pointer is published for
    # these until promotion moves their asset
    _unpublished: set[KeyRef] = field(default_factory=set, init=False)
    # The promote steps of assets this run publishes, recorded with the publish
    _moves: list[StepRow] = field(default_factory=list, init=False)
    # What earlier runs saved, read once the run has begun, so a key one saved
    # but never published is taken up, not fetched or built again
    _versions: tuple[VersionRow, ...] = field(default=(), init=False)
    _fetches: tuple[FetchRow, ...] = field(default=(), init=False)
    _checks: tuple[CheckRow, ...] = field(default=(), init=False)
    # What readers see as the run begins, and the order of each asset's keys
    _snapshot: Mapping[KeyRef, ContentHash] = field(default_factory=dict, init=False)
    _order: dict[AssetName, tuple[Key, ...]] = field(default_factory=dict, init=False)
    _profiles: StoredProfiles = field(default_factory=StoredProfiles, init=False)
    _probes: Probes = field(
        default_factory=lambda: Probes(heads={}, stale={}, rows=()), init=False
    )
    # Where each key a listing offered this run is
    _listed: dict[KeyRef, str] = field(default_factory=dict, init=False)
    # The assets promotion found may be proved by less than a full rebuild,
    # which the plan rebuilds that much of
    _proofs: dict[AssetName, ProofLevel] = field(default_factory=dict, init=False)

    def go(self, *, started: datetime, location: Path, code: Code) -> RunOutput:
        # Each source that lists its keys is asked what it offers first, so the
        # keys can be listed. Listed and hashed before anything is recorded, so
        # a graph the runner cannot run is refused with nothing written
        listed = list_keys(
            graph=self.graph, client=self.client, clock=self.clock, into=self.work
        )
        discovered = discovered_keys(
            graph=self.graph, listed=listed, snapshot=self.store.snapshot(at=None)
        )
        expected = expected_keys(
            graph=self.graph, clock=self.clock, discovered=discovered
        )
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
        listings = [self._listing(listed=each) for each in listed]
        self.ledger.record(rows=listings)
        self._listed = listed_urls(listed=listed)
        self._finish_publishes(hashes=hashes)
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
        self._probes = self._probe(expected=expected, reads=reads)
        # Before planning, so a released key is planned as pending, and what
        # reads it is built this run
        self._judge_held(expected=reads, hashes=hashes)
        # Before planning too, so what reads an asset promoted is planned
        # against what readers will see of it, and built this run
        self._promote(expected=expected, hashes=hashes)
        for ref in self._plan(expected=expected, hashes=hashes):
            self._work_on(ref=ref, expected=reads[ref], hashes=hashes)
        self._publish()
        steps = self.ledger.read(row_type=StepRow)
        standing = failed_attempts(steps=steps)
        ended = RunRow.model_validate(
            {
                **begun.model_dump(),
                "ended_at": self.clock.now(),
                # A key the graph no longer expects is nothing to report
                # A listing that failed is a failure too, though its keys
                # stand as they were
                "outcome": run_outcome(
                    standing=[
                        *(step for ref, step in standing.items() if ref in reads),
                        *listings,
                        # An asset promotion holds is held as a key is
                        *(
                            step
                            for asset, step in held_assets(steps=steps).items()
                            if asset in expected
                        ),
                    ]
                ),
            }
        )
        self.ledger.end_run(run=ended)
        self.ledger.export(root=location / ACCESS_CLASS, run=self.run)
        return RunOutput(run=ended, results=tuple(self._results.values()))

    def _finish_publishes(self, *, hashes: CodeHashes) -> None:
        # A run killed after it swapped current, but before the ledger recorded
        # that, left a snapshot readers see and the ledger does not know of.
        # Every run settles this before it publishes, so only the newest such
        # manifest can be current; one killed before its swap left a manifest
        # readers never saw, which is discarded, and its versions stay pending,
        # to be taken up by this run
        recorded = {entry.run for entry in self.ledger.read(row_type=SnapshotEntryRow)}
        # Every run and backfill plans before it publishes; a rollback plans
        # nothing, so a publish with no plan is one
        planned = {
            step.run
            for step in self.ledger.read(row_type=StepRow)
            if step.action == StepAction.PLAN
        }
        # The publish a killed run's was made over: what readers saw before it
        over: RunId | None = None
        for each in self.ledger.read(row_type=RunRow):
            if each.run in recorded:
                over = each.run
            elif each.outcome == RunOutcome.INTERRUPTED and self.store.published(
                run=each.run
            ):
                if not self.store.is_current(run=each.run):
                    self.store.discard(run=each.run)
                    continue
                before = {} if over is None else self.store.snapshot(at=over)
                if each.run in planned:
                    self._record_published(
                        run=each.run,
                        rows=self._promoted(run=each.run, before=before, hashes=hashes),
                    )
                else:
                    record_rollback(
                        ledger=self.ledger,
                        store=self.store,
                        run=each.run,
                        before=before,
                        step=self._settled(
                            run=each.run,
                            action=StepAction.ROLLBACK,
                            asset=None,
                            proof=None,
                        ),
                    )

    def _settled(
        self,
        *,
        run: RunId,
        action: StepAction,
        asset: AssetName | None,
        proof: ProofLevel | None,
    ) -> StepRow:
        # A step a killed run would have recorded with its publish, timed as
        # settled, as when the killed run took it is not known
        step = self._row(
            action=action,
            asset=asset,
            key=None,
            started=self.clock.now(),
            ended=_succeeded(bytes_written=0),
            proof=proof,
        )
        return step.model_copy(update={"run": run})

    def _promoted(
        self,
        *,
        run: RunId,
        before: Mapping[KeyRef, ContentHash],
        hashes: CodeHashes,
    ) -> list[StepRow]:
        # The promote steps a killed publish would have recorded with it. Nothing
        # but a promotion publishes a key of new logic beside the old, so an
        # asset readers saw built by other logic than now before the publish,
        # and see built as now after it, was promoted by it. An alias changes
        # nothing readers see, so it was recorded when decided
        after = self.store.snapshot(at=run)
        versions = self.ledger.read(row_type=VersionRow)
        promoted: list[StepRow] = []
        for asset, held in hashes.tables.items():
            refs = [ref for ref in after if ref.asset == asset]
            if logic_changed(
                refs=refs, hashes=held, snapshot=before, versions=versions
            ) and not logic_changed(
                refs=refs, hashes=held, snapshot=after, versions=versions
            ):
                # A promotion is of a declared change, which is rebuilt in
                # full whatever the asset's proof level (fryer.run.proof)
                promoted.append(
                    self._settled(
                        run=run, action=StepAction.PROMOTE, asset=asset, proof=IN_FULL
                    )
                )
        return promoted

    def _probe(
        self,
        *,
        expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
        reads: Mapping[KeyRef, ExpectedKey],
    ) -> Probes:
        # Only what the run may take: the keys asked for and what they read, so
        # a backfill of one key asks no source after any other
        asked = {ref for ref in reads if self.asked.asks(ref=ref)}
        wanted = asked | _upstream(refs=asked, expected=reads)
        started = self.clock.now()
        probes = probe_held(
            run=self.run,
            clock=self.clock,
            client=self.client,
            graph=self.graph,
            expected={
                asset: tuple(
                    each for each in keys if KeyRef(asset=asset, key=each.key) in wanted
                )
                for asset, keys in expected.items()
            },
            snapshot=self._snapshot,
            listed=self._listed,
            fetches=self._fetches,
            checks=self._checks,
            entries=self.ledger.read(row_type=SnapshotEntryRow),
            steps=self.ledger.read(row_type=StepRow),
        )
        # A run with no raw readers see asked nothing, so says nothing of it.
        # What each key asked was found to be is recorded with the step
        if probes.rows:
            step = self._step(
                action=StepAction.PROBE,
                ref=None,
                started=started,
                ended=_succeeded(bytes_written=0),
            )
            self.ledger.record(rows=[step, *probes.rows])
        return probes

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
                # With what the run released before it plans, which it publishes,
                # so a key released is planned as readers will see it, not
                # taken up again as a version not published yet
                snapshot=self._seen(),
                versions=self._versions,
                steps=self.ledger.read(row_type=StepRow),
            ),
            changed=self._probes.stale,
            budget=self.budget,
            asked=self.asked,
            proofs=self._proofs,
        )
        step = self._step(
            action=StepAction.PLAN,
            ref=None,
            started=started,
            ended=_succeeded(bytes_written=0),
        )
        self.ledger.record(rows=[step])
        self._unpublished.update(planned.unpublished)
        return list(planned.taken)

    def _promote(
        self,
        *,
        expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
        hashes: CodeHashes,
    ) -> None:
        # Of what readers see as the run begins, which every rebuild waiting
        # was compared against. A key a waiver released this run is published
        # by it already, as new data, so it is no rebuild; nor is its asset
        # ready while readers see it change. An asset is decided only by a run
        # that asks for every key of it, as it moves as a whole, so a backfill
        # decides only what it asks for
        current = current_data_ids(
            expected=expected, hashes=hashes.tables, snapshot=self._snapshot
        )
        runs = self.ledger.read(row_type=RunRow)
        self._proofs = proofs(
            declarations=self.graph.declarations,
            expected=expected,
            hashes=hashes.tables,
            snapshot=self._snapshot,
            versions=self._versions,
            runs=runs,
            goldens=self.goldens,
        )
        whole = {
            asset
            for asset, keys in expected.items()
            if all(
                self.asked.asks(ref=KeyRef(asset=asset, key=each.key)) for each in keys
            )
        }
        compared = [
            each
            for each in comparisons(
                versions=self._versions,
                inputs=self.ledger.read(row_type=InputRow),
                snapshot=self._snapshot,
                current=current,
                profiles=self._profiles,
            )
            if KeyRef.of(item=each) not in self._pointers
        ]
        moved: set[AssetName] = set()
        for each in ready(
            expected=expected,
            compared=compared,
            versions=self._versions,
            snapshot=self._snapshot,
            current=current,
            trusted=frozenset(
                trusted(
                    expected=expected,
                    hashes=hashes.tables,
                    snapshot=self._snapshot,
                    versions=self._versions,
                    current=current,
                    proofs=self._proofs,
                )
            ),
        ):
            if each.asset not in whole:
                continue
            promotion = decided(
                ready=each,
                undeclared=undeclared(
                    asset=each.asset,
                    differing=[
                        rebuild.comparison
                        for rebuild in each.rebuilt
                        if not rebuild.comparison.identical()
                    ],
                    hashes=hashes.tables[each.asset],
                    versions=self._versions,
                    runs=runs,
                    goldens=self.goldens,
                ),
            )
            self._decide(
                promotion=promotion,
                expected={each.key: each for each in expected[each.asset]},
                hashes=hashes.tables[each.asset],
            )
            moved.add(each.asset)
        # A hold whose asset no longer waits for promotion, as its change was
        # undone or changed again, stands no longer, and status says so
        started = self.clock.now()
        self.ledger.record(
            rows=[
                self._row(
                    action=StepAction.PROMOTE,
                    asset=asset,
                    key=None,
                    started=started,
                    ended=SKIPPED,
                    proof=None,
                )
                for asset in held_assets(steps=self.ledger.read(row_type=StepRow))
                if asset in whole and asset not in moved
            ]
        )
        # Read back, so the plan sees which rebuilds were aliased
        self._versions = self.ledger.read(row_type=VersionRow)

    def _decide(
        self,
        *,
        promotion: Promotion,
        expected: Mapping[Key, ExpectedKey],
        hashes: AssetHashes,
    ) -> None:
        started = self.clock.now()
        held = promotion.move == Move.HOLD
        # A step of the whole asset, as it moves as a whole
        step = self._row(
            action=StepAction.PROMOTE,
            asset=promotion.asset,
            key=None,
            started=started,
            ended=_Ended(
                outcome=StepOutcome.HELD if held else StepOutcome.SUCCEEDED,
                bytes_written=0,
                error=promotion.held_because,
            ),
            # Any asset proofs() left out was rebuilt in full
            proof=self._proofs.get(promotion.asset, IN_FULL),
        )
        # A promotion is recorded with the publish, in its one transaction, so
        # the ledger never says an asset moved that readers do not see moved;
        # one the ledger missed, as the run was killed after its swap, the next
        # run tells from the snapshot. An alias or a hold changes nothing
        # readers see of the keys they see, so is recorded now, and an alias's
        # new keys are published as any new key is, taken up by the plan under
        # the budget, so fryer plan shows them as this run works them, by this
        # run or a later one. The versions aliased hold what readers see
        # already, and so do those of the keys a proof level left unrebuilt
        promotes = promotion.move == Move.PROMOTE
        if promotes:
            self._moves.append(step)
        unrebuilt = [
            row
            for key in promotion.trusted
            for row in aliased_unrebuilt(
                run=self.run,
                ref=KeyRef(asset=promotion.asset, key=key),
                expected=expected[key],
                hashes=hashes,
                snapshot=self._snapshot,
                size=self.store.size(
                    content=self._snapshot[KeyRef(asset=promotion.asset, key=key)]
                ),
            )
        ]
        self.ledger.record_aliased(
            rows=[] if promotes else [step, *unrebuilt], versions=promotion.aliased
        )
        for key, content in promotion.pointers.items():
            ref = KeyRef(asset=promotion.asset, key=key)
            self._pointers[ref] = content
            # A key a waiver released this run is reported already
            if ref in self._outcomes:
                continue
            self._outcomes[ref] = StepOutcome.SUCCEEDED
            self._report(
                result=Built(
                    asset=ref.asset,
                    key=ref.key,
                    outcome=StepOutcome.SUCCEEDED,
                    content_hash=content,
                )
            )

    def _work_on(
        self, *, ref: KeyRef, expected: ExpectedKey, hashes: CodeHashes
    ) -> None:
        if ref.asset.startswith(RAW_PREFIX):
            code_hash = hashes.fetches[ref.asset]
            fetched = self._kept(
                contents=[
                    each.content_hash
                    for each in self._fetches
                    if KeyRef.of(item=each) == ref
                    and each.code_hash == code_hash
                    and cleared(fetch=each, checks=self._checks)
                    and self._offered(ref=ref, fetch=each)
                ]
            )
            if fetched is None:
                self._fetch(ref=ref, code_hash=code_hash)
            else:
                self._done(ref=ref, content=fetched)
            return
        if blocked(inputs=KeyRef.all_of(reads=expected.reads), outcomes=self._outcomes):
            self._skip(ref=ref)
            return
        # An input left alone this run, in a state a later step works on,
        # leaves what reads it alone too
        building = self._building(ref=ref, expected=expected, hashes=hashes)
        if building is None:
            return
        # Its input fetched again came out as it was, so readers already see
        # what this would build, and it is left as it is; or it would build
        # what a rollback withdrew, so readers keep what they see until a fix
        # changes its data id, as the planner says the next run
        if any(
            KeyRef.of(item=each) == ref
            and each.data_id == building.built
            and (
                each.content_hash == self._snapshot.get(ref)
                or each.status == VersionStatus.REJECTED
            )
            for each in self._versions
        ):
            return
        saved = self._kept(
            contents=[
                each.content_hash
                for each in self._versions
                if KeyRef.of(item=each) == ref
                and each.data_id == building.built
                and each.status == VersionStatus.PENDING
            ]
        )
        if saved is not None:
            self._done(ref=ref, content=saved)
            return
        self._build(ref=ref, building=building)

    def _building(
        self, *, ref: KeyRef, expected: ExpectedKey, hashes: CodeHashes
    ) -> _Building | None:
        # What a table key would be built from now, None while readers will not
        # see every key it reads
        held = self._seen()
        if not all(each in held for each in KeyRef.all_of(reads=expected.reads)):
            return None
        reads = {
            asset: {key: held[KeyRef(asset=asset, key=key)] for key in keys}
            for asset, keys in expected.reads.items()
        }
        parts = DataIdParts(
            **hashes.tables[ref.asset].model_dump(),
            inputs_hash=inputs_hash(inputs=reads),
        )
        return _Building(reads=reads, parts=parts, built=data_id(parts=parts))

    def _judge_held(
        self, *, expected: Mapping[KeyRef, ExpectedKey], hashes: CodeHashes
    ) -> None:
        # Every table key asked for that a check holds, whatever its backoff, as
        # judging what was kept costs no fetch and no build; a backfill releases
        # nothing it did not ask for. A key still held is left as it was, to be
        # built again once its backoff has passed, as before. Nor is one released
        # whose raw changed at its source: the plan builds it again from what
        # the source sends now, and a release of what that replaces would be
        # built over in the same run
        standing = failed_attempts(steps=self.ledger.read(row_type=StepRow))
        for ref, each in expected.items():
            if (
                ref in standing
                and not ref.asset.startswith(RAW_PREFIX)
                and self.asked.asks(ref=ref)
                and not any(
                    read in self._probes.stale
                    for read in _upstream(refs=[ref], expected=expected)
                )
            ):
                self._judge_again(
                    ref=ref, expected=each, hashes=hashes, attempt=standing[ref]
                )

    def _judge_again(
        self,
        *,
        ref: KeyRef,
        expected: ExpectedKey,
        hashes: CodeHashes,
        attempt: StepRow,
    ) -> None:
        building = self._building(ref=ref, expected=expected, hashes=hashes)
        if building is None:
            return
        version = held_version(
            ref=ref, attempt=attempt, versions=self._versions, built=building.built
        )
        if version is None or not self.store.holds(content=version.content_hash):
            return
        content = version.content_hash
        declaration = self.graph.declarations[ref.asset]
        validators = table_validators(
            table=table_of(declaration=declaration), keys=declaration.keys
        )
        try:
            profile = self._profiles.kept(content=content)
            baseline = self._baseline_of(ref=ref)
        except ProfileError:
            # Left held: built again, it meets the same profile, and fails as
            # a key judged against an unreadable profile does
            return
        stored = stored_judgement(
            version=version,
            attempt=attempt,
            checks=self._checks,
            profile=profile,
            baseline=baseline,
        )
        ruling = rejudge(stored=stored, validators=validators, waivers=self.waivers)
        if ruling.verdict == Verdict.HELD:
            return
        judged_at = self.clock.now()
        judgement = (
            Judgement(
                ref=ref,
                content_hash=content,
                checks=ruling.checks,
                waived=ruling.waived,
            )
            if ruling.verdict == Verdict.PASSED
            # Only its rows can settle it, which are read as stored, not built
            else judge_key(
                validators=validators,
                subject=Subject(
                    asset=ref.asset,
                    key=ref.key,
                    data=self.store.scan_object(content=content),
                    # As it was built from, since its data id is the one
                    # it was built under
                    inputs=self._inputs(declaration=declaration, building=building),
                    profile=profile,
                    baseline=baseline,
                    judged_at=judged_at,
                ),
                content=content,
                waivers=self.waivers,
            )
        )
        # Its rows judged again and held by the very checks that held them, as
        # a key still failing a check of its rows is each run: left as it was,
        # as a held verdict leaves it, so a hold records nothing new until what
        # its checks find changes, on whatever day it is judged
        if judgement.failed() and _findings(checks=judgement.checks) == _findings(
            checks=stored.checks
        ):
            return
        # Content of a change of logic, released, still waits for promotion,
        # as does a new key of an asset whose logic changed: a waiver excuses
        # its checks, not the change
        if logic_changed(
            refs=[KeyRef(asset=ref.asset, key=key) for key in self._order[ref.asset]],
            hashes=hashes.tables[ref.asset],
            snapshot=self._snapshot,
            versions=self._versions,
        ):
            self._unpublished.add(ref)
        again = judged_again(
            version=version, run=self.run, passed=not judgement.failed()
        )
        self._versions = (*self._versions, again)
        self.ledger.record(
            rows=[again, *self._judged(judgement=judgement, at=judged_at)]
        )
        self._decided(judgement=judgement)

    def _baseline_of(self, *, ref: KeyRef) -> Baseline:
        return baseline_of(
            ref=ref,
            order=self._order[ref.asset],
            previous=self._snapshot.get(ref),
            seen=self._seen(),
            profiles=self._profiles,
        )

    def _seen(self) -> dict[KeyRef, ContentHash]:
        # What readers will see once the run publishes what it has made so far
        return {**self._snapshot, **self._pointers}

    def _offered(self, *, ref: KeyRef, fetch: FetchRow) -> bool:
        # Whether a download is of what the source offers now, as far as the
        # run knows: one whose source changed is taken up only if it is the
        # key's newest fetch and of the file the probe found. An older one
        # matching may be a different file of the same size, and taking it up
        # records no fetch, so the key would be found changed again next run
        if ref not in self._probes.stale:
            return True
        probed = self._probes.heads.get(ref)
        newest = [each for each in self._fetches if KeyRef.of(item=each) == ref][-1]
        return (
            probed is not None
            and fetch == newest
            and unchanged(probed=probed, fetch=fetch)
        )

    def _kept(self, *, contents: Sequence[ContentHash]) -> ContentHash | None:
        # The newest an earlier run saved that the store still holds
        return next(
            (each for each in reversed(contents) if self.store.holds(content=each)),
            None,
        )

    def _fetch(self, *, ref: KeyRef, code_hash: str) -> None:
        declaration = self.graph.declarations[ref.asset.removeprefix(RAW_PREFIX)]
        source = source_of(declaration=declaration)
        started = self.clock.now()
        try:
            download = pattern_of(asset=ref.asset, source=source).fetch(
                client=self.client,
                source=source,
                located=located(
                    source=source,
                    keys=declaration.keys,
                    ref=ref,
                    listed=self._listed,
                    fetches=self._fetches,
                ),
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

    def _inputs(
        self, *, declaration: Declaration, building: _Building
    ) -> Mapping[AssetName, pl.LazyFrame]:
        # What a key is built from and judged against: the tables a derived
        # key reads, or none for a table built from its own source's raw
        if declaration.source is not None:
            return NO_INPUTS
        return input_frames(store=self.store, reads=building.reads)

    def _made(
        self,
        *,
        ref: KeyRef,
        declaration: Declaration,
        table: Table,
        inputs: Mapping[AssetName, pl.LazyFrame],
    ) -> ContentHash:
        if declaration.source is None:
            return derive_key(
                store=self.store,
                build=derived_build(declaration=declaration),
                table=table,
                inputs=inputs,
            )
        return build_key(
            store=self.store,
            into=self.store,
            source=declaration.source,
            table=table,
            key=ref.key,
            # A config-driven table reads its own source's raw, key for key
            raw=self._seen()[KeyRef(asset=f"{RAW_PREFIX}{ref.asset}", key=ref.key)],
            work=self.work,
        )

    def _build(self, *, ref: KeyRef, building: _Building) -> None:
        declaration = self.graph.declarations[ref.asset]
        table = table_of(declaration=declaration)
        started = self.clock.now()
        try:
            inputs = self._inputs(declaration=declaration, building=building)
            content = self._made(
                ref=ref, declaration=declaration, table=table, inputs=inputs
            )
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
            baseline = self._baseline_of(ref=ref)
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
            validators=table_validators(table=table, keys=declaration.keys),
            subject=Subject(
                asset=ref.asset,
                key=ref.key,
                data=self.store.scan_object(content=content),
                inputs=inputs,
                profile=profile,
                baseline=baseline,
                judged_at=judged_at,
            ),
            content=content,
            waivers=self.waivers,
        )
        version = VersionRow(
            run=self.run,
            asset=ref.asset,
            key=ref.key,
            content_hash=content,
            data_id=building.built,
            **building.parts.model_dump(),
            bytes=size,
            # Published with the rest of the run, or taken up by the next; a
            # held one is kept unpublished, to be inspected or waived
            status=(
                VersionStatus.HELD if judgement.failed() else VersionStatus.PENDING
            ),
        )
        inputs = [
            InputRow(
                data_id=building.built,
                input_asset=asset,
                input_key=key,
                input_content_hash=read,
            )
            for asset, keys in building.reads.items()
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
        self._record_published(run=self.run, rows=[*self._moves, step])

    def _record_published(self, *, run: RunId, rows: Sequence[Row]) -> None:
        # Read back from the manifest, so the entries are what readers see
        record = publish_record(
            run=run,
            snapshot=self.store.snapshot(at=run),
            versions=self.ledger.read(row_type=VersionRow),
        )
        self.ledger.record_published(
            rows=[*record.entries, *rows], versions=record.pending
        )

    def _judged(self, *, judgement: Judgement, at: datetime) -> list[Row]:
        # The step starts when the key is judged, so re-judging it from its
        # stored profile later judges it at the same time
        step = self._step(
            action=StepAction.VALIDATE,
            ref=judgement.ref,
            started=at,
            ended=_Ended(outcome=judgement.outcome(), bytes_written=0, error=None),
        )
        return [
            *judgement.check_rows(run=self.run),
            *judgement.waiver_rows(run=self.run),
            step,
        ]

    def _decided(self, *, judgement: Judgement) -> None:
        result = judgement.result()
        if isinstance(result, Held):
            # Readers keep what they see, and what reads it is skipped
            self._outcomes[judgement.ref] = StepOutcome.HELD
            self._report(result=result)
            return
        self._done(ref=judgement.ref, content=judgement.content_hash)

    def _done(self, *, ref: KeyRef, content: ContentHash) -> None:
        self._outcomes[ref] = StepOutcome.SUCCEEDED
        # Raw fetched again as it was is no news to readers, so publishes nothing;
        # a table key is, as its version waits to be published, unless the plan
        # left it unpublished: readers keep what they see, and its version
        # stays pending until promotion decides (step 7.3)
        if ref not in self._unpublished and (
            not ref.asset.startswith(RAW_PREFIX) or self._snapshot.get(ref) != content
        ):
            self._pointers[ref] = content
        self._report(
            result=Built(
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
        self._report(
            result=Failed(
                asset=ref.asset, key=ref.key, outcome=StepOutcome.FAILED, error=reason
            )
        )

    def _report(self, *, result: KeyResult) -> None:
        self._results[KeyRef.of(item=result)] = result

    def _skip(self, *, ref: KeyRef) -> None:
        self._outcomes[ref] = StepOutcome.SKIPPED
        step = self._step(
            action=StepAction.BUILD, ref=ref, started=self.clock.now(), ended=SKIPPED
        )
        self.ledger.record(rows=[step])
        self._report(
            result=Skipped(asset=ref.asset, key=ref.key, outcome=StepOutcome.SKIPPED)
        )

    def _listing(self, *, listed: Listed) -> StepRow:
        # A probe of the whole asset, so it is no key's attempt
        return StepRow(
            run=self.run,
            action=StepAction.PROBE,
            asset=listed.asset,
            key=None,
            started_at=listed.started_at,
            ended_at=listed.ended_at,
            bytes_written=0,
            spend_gbp=0.0,
            outcome=StepOutcome.SUCCEEDED
            if listed.error is None
            else StepOutcome.FAILED,
            error=listed.error,
            proof_kind=None,
            proof_keys=None,
        )

    def _step(
        self,
        *,
        action: StepAction,
        ref: KeyRef | None,
        started: datetime,
        ended: _Ended,
    ) -> StepRow:
        return self._row(
            action=action,
            asset=None if ref is None else ref.asset,
            key=None if ref is None else ref.key,
            started=started,
            ended=ended,
            proof=None,
        )

    def _row(  # noqa: PLR0913 - a step, whole
        self,
        *,
        action: StepAction,
        asset: AssetName | None,
        key: Key | None,
        started: datetime,
        ended: _Ended,
        proof: ProofLevel | None,
    ) -> StepRow:
        return StepRow(
            run=self.run,
            action=action,
            asset=asset,
            key=key,
            started_at=started,
            ended_at=self.clock.now(),
            bytes_written=ended.bytes_written,
            # Nothing here is paid for
            spend_gbp=0.0,
            outcome=ended.outcome,
            error=ended.error,
            proof_kind=None if proof is None else proof.kind,
            proof_keys=None if proof is None else proof.keys,
        )


def _upstream(
    *, refs: Iterable[KeyRef], expected: Mapping[KeyRef, ExpectedKey]
) -> set[KeyRef]:
    # Every key the keys read, at any depth; the graph has no cycle, so it ends
    reads = [read for ref in refs for read in KeyRef.all_of(reads=expected[ref].reads)]
    for read in reads:
        reads.extend(KeyRef.all_of(reads=expected[read].reads))
    return set(reads)


def _findings(*, checks: Sequence[Check]) -> Counter[Finding]:
    return Counter(check.finding() for check in checks)

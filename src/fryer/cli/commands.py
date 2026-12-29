import tempfile
from pathlib import Path
from typing import TYPE_CHECKING

from fryer.cli.console import Console
from fryer.core.graph import GraphError, load_graph
from fryer.core.keys import expected_keys
from fryer.core.settings import load_settings
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.run.against import against, declared_at
from fryer.run.code import code_hashes
from fryer.run.discovery import discovered_keys
from fryer.run.next_plan import next_plan
from fryer.run.planner import Holdings
from fryer.run.proof import proofs
from fryer.run.retention import retain
from fryer.run.rollback import rollback
from fryer.run.runner import run
from fryer.run.status import seen_snapshot, status
from fryer.run.verify import verify
from fryer.store.disk import DiskStore
from fryer.store.exported import exported
from fryer.store.lookup import ACCESS_CLASS
from fryer.validate.waiver import load_waivers

if TYPE_CHECKING:
    from datetime import timedelta

    from fryer.cli.machine import Machine
    from fryer.core.graph import Graph
    from fryer.core.ids import RunId
    from fryer.core.settings import Settings
    from fryer.run.budget import Budget, Plan
    from fryer.run.key_filter import KeyFilter
    from fryer.run.output import (
        AgainstOutput,
        PlanOutput,
        RetainOutput,
        RollbackOutput,
        RunOutput,
        StatusOutput,
        VerifyOutput,
    )


class CommandError(Exception):
    pass


def plan_command(*, machine: Machine, budget: Budget, asked: KeyFilter) -> PlanOutput:
    return planned(
        machine=machine, root=_root(machine=machine), budget=budget, asked=asked
    ).output


def planned(*, machine: Machine, root: Path, budget: Budget, asked: KeyFilter) -> Plan:
    # Changes nothing: judged from the ledger's newest export alone, as the
    # console judges, so fryer plan and the Plan page show one plan. It does
    # not see what a run killed part way saved, which the next run takes up
    graph = load_graph(directory=machine.datasets)
    _refuse_unknown(asked=asked, graph=graph)
    known = exported(root=root)
    snapshot = seen_snapshot(exported=known)
    # Without asking the sources, so a source that lists its keys is planned
    # with the keys readers see, and a release it has just added is not shown
    expected = expected_keys(
        graph=graph,
        clock=machine.clock,
        discovered=discovered_keys(graph=graph, listed=(), snapshot=snapshot),
    )
    hashes = code_hashes(graph=graph, code=machine.code(), assets=expected)
    return next_plan(
        planned_at=machine.clock.now(),
        expected=expected,
        hashes=hashes,
        holdings=Holdings(
            snapshot=snapshot,
            versions=known.versions,
            steps=known.steps,
        ),
        # Changes nothing and reaches no source, so nothing is probed: raw
        # readers see is shown current, though the run may find it changed
        changed={},
        budget=budget,
        asked=asked,
        # As the run will find them, so the plan rebuilds what the run would
        proofs=proofs(
            declarations=graph.declarations,
            expected=expected,
            hashes=hashes.tables,
            snapshot=snapshot,
            versions=known.versions,
            runs=known.runs,
            goldens=machine.goldens,
        ),
    )


def against_command(*, machine: Machine, ref: str) -> AgainstOutput:
    # From code alone, reading no space, so CI, which has none, can say what a
    # pull request would rebuild in production
    now = declared_at(
        graph=load_graph(directory=machine.datasets),
        code=machine.code(),
        goldens=machine.goldens,
        commit=None,
    )
    with machine.commits.checked_out(ref=ref) as tree:
        try:
            graph = load_graph(directory=tree.datasets)
        except GraphError as error:
            msg = f"the declarations at {ref} do not load as declared now: {error}"
            raise CommandError(msg) from error
        then = declared_at(
            graph=graph,
            code=tree.code,
            goldens=machine.goldens,
            commit=tree.code.git_sha,
        )
    return against(ref=ref, now=now, then=then)


def run_command(*, machine: Machine, budget: Budget, asked: KeyFilter) -> RunOutput:
    # A scheduled run asks for every key; a backfill for those it names
    settings = _settings(machine=machine)
    graph = load_graph(directory=machine.datasets)
    _refuse_unknown(asked=asked, graph=graph)
    # Read before anything is fetched, so a waiver that does not load refuses
    # the run with nothing written
    waivers = load_waivers(path=machine.waivers)
    code = machine.code()
    with HttpClient(
        transport=machine.transport(),
        policy=POLITE,
        clock=machine.clock,
        sleep=machine.sleep,
    ) as client:
        return run(
            settings=settings,
            graph=graph,
            clock=machine.clock,
            client=client,
            code=code,
            budget=budget,
            waivers=waivers,
            asked=asked,
            goldens=machine.goldens,
            free_space=machine.free_space,
        )


def rollback_command(*, machine: Machine, to: RunId) -> RollbackOutput:
    # The space a run writes to, under the same lock, so no run is mid-publish
    return rollback(
        settings=_settings(machine=machine),
        clock=machine.clock,
        code=machine.code(),
        to=to,
    )


def retain_command(
    *,
    machine: Machine,
    kept_for: timedelta,
    pinned: frozenset[RunId],
    dry_run: bool,
) -> RetainOutput:
    # The space a run writes to, under the same lock, so no run is mid-publish
    return retain(
        settings=_settings(machine=machine),
        clock=machine.clock,
        kept_for=kept_for,
        pinned=pinned,
        dry_run=dry_run,
    )


def status_command(*, machine: Machine) -> StatusOutput:
    return status(
        checked_at=machine.clock.now(), exported=exported(root=_root(machine=machine))
    )


def verify_command(*, machine: Machine, run: RunId) -> VerifyOutput:
    # Reads the space a run writes to, and writes nothing to it: each key is
    # rebuilt into a temporary store of its own, never published, so readers
    # see nothing of it, and a run may go on meanwhile
    space = _space(settings=_settings(machine=machine))
    with tempfile.TemporaryDirectory() as scratch:
        return verify(
            run=run,
            exported=exported(root=space / ACCESS_CLASS),
            store=DiskStore(location=space),
            graph=load_graph(directory=machine.datasets),
            code=machine.code(),
            scratch=Path(scratch),
            verified_at=machine.clock.now(),
        )


def ui_command(*, machine: Machine, port: int) -> int:
    # The space status reads, and through the same ledger export, so the
    # console shows what status says. Every page in the folder, which marimo
    # lists to choose from, so a new page needs no list of them
    return machine.serve(
        console=Console(
            pages=machine.console,
            root=_root(machine=machine),
            port=port,
            environ=dict(machine.environ),
        )
    )


def _refuse_unknown(*, asked: KeyFilter, graph: Graph) -> None:
    # Before anything is read or recorded, so a mistyped filter is not taken
    # for one with nothing to do
    unknown = sorted((asked.assets or frozenset()) - set(graph.inputs))
    if unknown:
        msg = f"no asset is named {', '.join(unknown)}"
        raise CommandError(msg)
    if asked.backwards():
        msg = (
            f"the first key asked for, {asked.first}, comes after the last,"
            f" {asked.last}"
        )
        raise CommandError(msg)


def _settings(*, machine: Machine) -> Settings:
    return load_settings(environ=machine.environ, user=machine.user)


def _root(*, machine: Machine) -> Path:
    # The access class's tree of the write space, where its ledger is exported
    return _space(settings=_settings(machine=machine)) / ACCESS_CLASS


def _space(*, settings: Settings) -> Path:
    # The space a run writes to, the one whose plan and status these are
    if settings.path_write is None:
        msg = "this reads the space a run writes to, so it needs FRYER_PATH_WRITE"
        raise CommandError(msg)
    return settings.path_write

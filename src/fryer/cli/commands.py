from typing import TYPE_CHECKING

from fryer.core.graph import load_graph
from fryer.core.keys import expected_keys
from fryer.core.settings import load_settings
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.run.code import code_hashes
from fryer.run.next_plan import next_plan
from fryer.run.planner import Holdings
from fryer.run.runner import run
from fryer.run.status import status
from fryer.store.exported import exported
from fryer.store.lookup import ACCESS_CLASS
from fryer.store.manifests import Manifests

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.cli.machine import Machine
    from fryer.core.settings import Settings
    from fryer.run.budget import Budget
    from fryer.run.output import PlanOutput, RunOutput, StatusOutput


class CommandError(Exception):
    pass


def plan_command(*, machine: Machine, budget: Budget) -> PlanOutput:
    # Changes nothing: judged as a reader judges, from what readers see and
    # the ledger's newest export, so it does not see what a run killed part
    # way saved, which the next run takes up
    root = _space(settings=_settings(machine=machine)) / ACCESS_CLASS
    graph = load_graph(directory=machine.datasets)
    expected = expected_keys(graph=graph, clock=machine.clock, discovered={})
    known = exported(root=root)
    return next_plan(
        planned_at=machine.clock.now(),
        expected=expected,
        hashes=code_hashes(graph=graph, code=machine.code(), assets=expected),
        holdings=Holdings(
            snapshot=dict(Manifests(root=root).snapshot(at=None)),
            versions=known.versions,
            steps=known.steps,
        ),
        budget=budget,
    ).output


def run_command(*, machine: Machine, budget: Budget) -> RunOutput:
    settings = _settings(machine=machine)
    graph = load_graph(directory=machine.datasets)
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
        )


def status_command(*, machine: Machine) -> StatusOutput:
    root = _space(settings=_settings(machine=machine)) / ACCESS_CLASS
    return status(checked_at=machine.clock.now(), exported=exported(root=root))


def _settings(*, machine: Machine) -> Settings:
    return load_settings(environ=machine.environ, user=machine.user)


def _space(*, settings: Settings) -> Path:
    # The space a run writes to, the one whose plan and status these are
    if settings.path_write is None:
        msg = "this reads the space a run writes to, so it needs FRYER_PATH_WRITE"
        raise CommandError(msg)
    return settings.path_write

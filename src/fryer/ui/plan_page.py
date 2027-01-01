from collections import Counter
from typing import TYPE_CHECKING

import marimo as mo

from fryer.cli.commands import planned
from fryer.cli.main import DAILY
from fryer.cli.tables import PLAN_HEADER, plan_rows, timestamp
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import KeyState
from fryer.ui.html import html_table

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from fryer.cli.machine import Machine
    from fryer.run.budget import Plan
    from fryer.run.output import PlannedKey


def plan_page(*, root: Path, machine: Machine) -> mo.Html:
    # The next scheduled run's plan, made as fryer plan makes it, from the
    # checkout's declarations, code and goldens and root's ledger export
    plan = planned(machine=machine, root=root, budget=DAILY, asked=EVERY_KEY)
    return mo.vstack(
        [
            mo.md(
                "# Plan\n\nWhat the next scheduled run would do, planned at"
                f" {timestamp(at=plan.output.planned_at)}: it works on"
                f" {len(plan.taken)} of {len(plan.output.keys)} keys within its"
                " budget."
            ),
            mo.Html(states(keys=plan.output.keys)),
            mo.Html(keys_table(plan=plan)),
        ]
    )


STATES_HEADER = ("State", "Keys")


def states(*, keys: Sequence[PlannedKey]) -> str:
    return html_table(header=STATES_HEADER, rows=state_counts(keys=keys))


def state_counts(*, keys: Sequence[PlannedKey]) -> list[tuple[str, str]]:
    # How many keys are in each state, as the Plan and Asset pages count them
    counts = Counter(each.state for each in keys)
    return [(state, str(counts[state])) for state in KeyState if counts[state]]


def keys_table(*, plan: Plan) -> str:
    # Every expected key, current ones too, in the order a run takes them
    return html_table(
        header=tuple(each.capitalize() for each in PLAN_HEADER),
        rows=plan_rows(output=plan.output),
    )

from collections import Counter
from typing import TYPE_CHECKING

import marimo as mo

from fryer.cli.commands import planned
from fryer.cli.main import DAILY
from fryer.cli.tables import timestamp
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import KeyState
from fryer.ui.html import html_table

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.cli.machine import Machine
    from fryer.run.budget import Plan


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
            mo.Html(states(plan=plan)),
            mo.Html(keys_table(plan=plan)),
        ]
    )


def states(*, plan: Plan) -> str:
    counts = Counter(each.state for each in plan.output.keys)
    return html_table(
        header=("State", "Keys"),
        rows=[(state, str(counts[state])) for state in KeyState if counts[state]],
    )


def keys_table(*, plan: Plan) -> str:
    # Every expected key, current ones too, in the order a run takes them
    return html_table(
        header=("Asset", "Key", "State", "Estimated bytes", "Reason"),
        rows=[
            (
                each.asset,
                each.key,
                each.state,
                "" if each.estimated_bytes is None else f"{each.estimated_bytes:,}",
                each.reason,
            )
            for each in plan.output.keys
        ],
    )

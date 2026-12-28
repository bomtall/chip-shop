from typing import TYPE_CHECKING

import marimo as mo

from fryer.cli.tables import SHORT_HASH, timestamp
from fryer.store.exported import exported
from fryer.ui.html import html_table
from fryer.ui.runs import last_runs

if TYPE_CHECKING:
    from datetime import datetime
    from pathlib import Path

    from fryer.store.ledger_export import RunRow, StepRow
    from fryer.ui.runs import RunHistory

# Enough to see the nights since a change; older runs stay in the export
LAST_RUNS = 20


def runs_page(*, root: Path) -> mo.Html:
    # root is an access class's tree, read through its ledger export alone,
    # as fryer status reads it
    runs = last_runs(exported=exported(root=root), count=LAST_RUNS)
    if not runs:
        return mo.md("# Runs\n\nNo run has been exported yet.")
    return mo.vstack(
        [
            mo.md(f"# Runs\n\nThe last {len(runs)}, newest first."),
            mo.Html(runs_table(runs=runs)),
            mo.accordion(
                {
                    f"{each.run.run} · {each.run.outcome}": _steps(steps=each.steps)
                    for each in runs
                }
            ),
        ]
    )


def took(*, started_at: datetime, ended_at: datetime | None) -> str:
    if ended_at is None:
        return "not ended"
    return f"{(ended_at - started_at).total_seconds():,.1f} s"


def commit(*, run: RunRow) -> str:
    # A dirty tree's sha names a commit the run did not run as it was
    dirty = ", dirty" if run.git_dirty else ""
    return f"{run.git_sha[:SHORT_HASH]}{dirty}"


def runs_table(*, runs: tuple[RunHistory, ...]) -> str:
    return html_table(
        header=("Run", "Outcome", "Started", "Took", "Keys", "Steps", "Commit"),
        rows=[
            (
                each.run.run,
                each.run.outcome,
                timestamp(at=each.run.started_at),
                took(started_at=each.run.started_at, ended_at=each.run.ended_at),
                str(each.keys),
                str(len(each.steps)),
                commit(run=each.run),
            )
            for each in runs
        ],
    )


def _steps(*, steps: tuple[StepRow, ...]) -> mo.Html:
    if not steps:
        return mo.md("No steps recorded.")
    return mo.Html(steps_table(steps=steps))


def steps_table(*, steps: tuple[StepRow, ...]) -> str:
    return html_table(
        header=(
            "Action",
            "Asset",
            "Key",
            "Outcome",
            "Started",
            "Took",
            "Bytes written",
            "Error",
        ),
        rows=[
            (
                step.action,
                "" if step.asset is None else step.asset,
                "" if step.key is None else step.key,
                step.outcome,
                timestamp(at=step.started_at),
                took(started_at=step.started_at, ended_at=step.ended_at),
                f"{step.bytes_written:,}",
                "" if step.error is None else step.error,
            )
            for step in steps
        ],
    )

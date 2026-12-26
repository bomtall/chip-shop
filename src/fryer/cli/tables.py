from typing import TYPE_CHECKING

from fryer.run.output import (
    AgainstOutput,
    Built,
    Expected,
    Failed,
    Held,
    PlanOutput,
    RunOutput,
)

if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import datetime

    from fryer.run.output import KeyResult, Output, StatusOutput
    from fryer.store.ledger_export import RunRow
    from fryer.validate.validator import Check

# Enough of a content hash or a commit to tell one from another; the JSON
# holds them whole
SHORT_HASH = 12
GAP = "  "


def human(*, output: Output) -> str:
    # For a person at a terminal; scripts and the console read the JSON
    if isinstance(output, PlanOutput):
        return _plan(output=output)
    if isinstance(output, RunOutput):
        return _run(output=output)
    if isinstance(output, AgainstOutput):
        return _against(output=output)
    return _status(output=output)


def _plan(*, output: PlanOutput) -> str:
    return f"planned at {_time(at=output.planned_at)}\n" + _table(
        header=("asset", "key", "state", "estimated bytes", "reason"),
        rows=[
            (
                each.asset,
                each.key,
                each.state,
                "" if each.estimated_bytes is None else f"{each.estimated_bytes:,}",
                each.reason,
            )
            for each in output.keys
        ],
    )


def _against(*, output: AgainstOutput) -> str:
    dirty = ", with uncommitted changes" if output.dirty else ""
    text = (
        f"{output.head[:SHORT_HASH]}{dirty} against {output.against}"
        f" ({output.commit[:SHORT_HASH]})\n"
    )
    if output.hashing_changed:
        text += (
            "the code that works out data ids changed, and both are hashed by the"
            " code now, so every asset's data id may change beyond what is shown\n"
        )
    # An asset of the same logic that reads one whose logic changes rebuilds
    # too, as new data, so its reviewer is shown it
    moving = [
        each
        for each in output.assets
        if each.expected != Expected.UNCHANGED or each.upstream
    ]
    unchanged = len(output.assets) - len(moving)
    if moving:
        text += _table(
            header=("asset", "expected", "proof", "rebuilds", "reason"),
            rows=[
                (each.asset, each.expected, each.proof, each.rebuilds, each.reason)
                for each in moving
            ],
        )
    return text + f"{unchanged} of {len(output.assets)} assets unchanged\n"


def _run(*, output: RunOutput) -> str:
    head = _run_line(run=output.run)
    if not output.results:
        return f"{head}nothing to do\n"
    return head + _table(
        header=("asset", "key", "outcome", "detail"),
        rows=[
            (result.asset, result.key, result.outcome, _detail(result=result))
            for result in output.results
        ],
    )


def _status(*, output: StatusOutput) -> str:
    text = f"checked at {_time(at=output.checked_at)}\n"
    text += (
        "no run yet\n" if output.last_run is None else _run_line(run=output.last_run)
    )
    text += "\nheld\n" + _table(
        header=("asset", "key", "content", "run", "failed checks"),
        rows=[
            (
                each.asset,
                each.key,
                each.content_hash[:SHORT_HASH],
                each.run,
                _checks(checks=each.failed_checks),
            )
            for each in output.held
        ],
    )
    text += "\nheld assets\n" + _table(
        header=("asset", "run", "reason"),
        rows=[(each.asset, each.run, each.reason) for each in output.held_assets],
    )
    return (
        text
        + "\nfreshness\n"
        + _table(
            header=("asset", "newest key", "changed at"),
            rows=[
                (each.asset, each.newest_key, _time(at=each.changed_at))
                for each in output.freshness
            ],
        )
    )


def _run_line(*, run: RunRow) -> str:
    ended = "not ended" if run.ended_at is None else f"ended {_time(at=run.ended_at)}"
    return (
        f"run {run.run}: {run.outcome}, started {_time(at=run.started_at)}, {ended}\n"
    )


def _detail(*, result: KeyResult) -> str:
    if isinstance(result, Built):
        return result.content_hash[:SHORT_HASH]
    if isinstance(result, Held):
        held = _checks(checks=result.failed_checks)
        return f"{result.content_hash[:SHORT_HASH]} held by {held}"
    if isinstance(result, Failed):
        return result.error
    return "an input failed or was held"


def _checks(*, checks: Sequence[Check]) -> str:
    return ", ".join(
        str(check.validator)
        if check.column_name is None
        else f"{check.validator} on {check.column_name}"
        for check in checks
    )


def _time(*, at: datetime) -> str:
    return f"{at:%Y-%m-%dT%H:%M:%SZ}"


def _table(*, header: Sequence[str], rows: Sequence[Sequence[str]]) -> str:
    # Plain columns, padded to the widest cell; an empty table says so
    if not rows:
        return "none\n"
    widths = [max(map(len, column)) for column in zip(header, *rows, strict=True)]
    return "".join(
        GAP.join(
            cell.ljust(width) for cell, width in zip(row, widths, strict=True)
        ).rstrip()
        + "\n"
        for row in (header, *rows)
    )

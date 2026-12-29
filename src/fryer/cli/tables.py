import unicodedata
from typing import TYPE_CHECKING

from fryer.run.alert import check_name
from fryer.run.output import (
    AgainstOutput,
    Built,
    Differed,
    Expected,
    Failed,
    Held,
    Matched,
    PlanOutput,
    RetainOutput,
    RollbackOutput,
    RunOutput,
    VerifyOutput,
)

if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import datetime

    from fryer.run.output import KeyResult, Output, StatusOutput, VerifiedKey
    from fryer.store.ledger_export import RunRow
    from fryer.validate.validator import Check

# Enough of a content hash or a commit to tell one from another; the JSON
# holds them whole
SHORT_HASH = 12
GAP = "  "
PLAN_HEADER = ("asset", "key", "state", "estimated bytes", "reason")
# Unicode's control, format and line or paragraph separator categories: a
# line break, an escape that drives a terminal, or a mark that reorders or
# hides text
CONTROL = frozenset({"Cc", "Cf", "Zl", "Zp"})


def human(*, output: Output) -> str:
    # For a person at a terminal; scripts and the console read the JSON
    if isinstance(output, PlanOutput):
        return _plan(output=output)
    if isinstance(output, RunOutput):
        return _run(output=output)
    if isinstance(output, AgainstOutput):
        return _against(output=output)
    if isinstance(output, VerifyOutput):
        return _verify(output=output)
    if isinstance(output, RollbackOutput | RetainOutput):
        return _tended(output=output)
    return _status(output=output)


def _tended(*, output: RollbackOutput | RetainOutput) -> str:
    # What a person ran to change what a space keeps, other than by a run
    if isinstance(output, RollbackOutput):
        return _rollback(output=output)
    return _retain(output=output)


def _total(*, output: RetainOutput) -> int:
    return sum(each.bytes for each in output.objects)


def _retain(*, output: RetainOutput) -> str:
    removed = "would remove" if output.dry_run else "removed"
    pinned = ", ".join(output.pinned) or "none"
    return (
        f"retained at {timestamp(at=output.retained_at)}, keeping what readers"
        f" saw since {timestamp(at=output.replaced_before)}; pinned: {pinned}\n"
        f"{removed} snapshots: {len(output.snapshots)}, objects:"
        f" {len(output.objects)}, bytes: {_total(output=output):,}\n"
        + _table(
            header=("removed", "name", "bytes"),
            rows=[
                *(("snapshot", run, "") for run in output.snapshots),
                *(
                    ("object", each.content_hash[:SHORT_HASH], f"{each.bytes:,}")
                    for each in output.objects
                ),
            ],
        )
    )


def _rollback(*, output: RollbackOutput) -> str:
    return (
        _run_line(run=output.run)
        + f"readers see what run {output.to} published\n"
        + _table(
            header=("asset", "key", "withdrawn", "restored", "rejected"),
            rows=[
                (
                    each.asset,
                    each.key,
                    each.withdrawn[:SHORT_HASH],
                    "" if each.restored is None else each.restored[:SHORT_HASH],
                    "yes" if each.rejected else "no",
                )
                for each in output.withdrawn
            ],
        )
    )


def _plan(*, output: PlanOutput) -> str:
    return f"planned at {timestamp(at=output.planned_at)}\n" + _table(
        header=PLAN_HEADER, rows=plan_rows(output=output)
    )


def plan_rows(*, output: PlanOutput) -> list[tuple[str, ...]]:
    # One row per expected key, as fryer plan and the Plan page both show it
    return [
        (
            each.asset,
            each.key,
            each.state,
            "" if each.estimated_bytes is None else f"{each.estimated_bytes:,}",
            each.reason,
        )
        for each in output.keys
    ]


def _against(*, output: AgainstOutput) -> str:
    text = (
        f"{output.head[:SHORT_HASH]}{uncommitted(dirty=output.dirty)}"
        f" against {output.against}"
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


def _verify(*, output: VerifyOutput) -> str:
    run = output.run
    # A dirty tree on either side means its commit is not all of its code
    text = _run_line(run=run) + (
        f"built by {run.git_sha[:SHORT_HASH]}{uncommitted(dirty=run.git_dirty)},"
        f" image {_image(digest=run.image_digest)};"
        f" rebuilt by {output.head[:SHORT_HASH]}{uncommitted(dirty=output.dirty)},"
        f" image {_image(digest=output.image_digest)}\n"
    )
    # The environment hash covers Python packages alone, so another image is
    # said apart: its system libraries may build other content
    if output.image_digest != run.image_digest:
        text += "another image, whose system libraries may build other content\n"
    if not output.keys:
        return f"{text}nothing built\n"
    matched = sum(isinstance(each, Matched) for each in output.keys)
    return (
        text
        + _table(
            header=("asset", "key", "outcome", "changed since", "detail"),
            rows=[
                (
                    each.asset,
                    each.key,
                    each.outcome,
                    ", ".join(each.changed),
                    _verified(key=each),
                )
                for each in output.keys
            ],
        )
        + f"{matched} of {len(output.keys)} keys rebuilt to the content recorded\n"
    )


def uncommitted(*, dirty: bool) -> str:
    return ", with uncommitted changes" if dirty else ""


def _verified(*, key: VerifiedKey) -> str:
    if isinstance(key, Matched):
        return key.recorded[:SHORT_HASH]
    if isinstance(key, Differed):
        # Perhaps expected where its logic changed since; not where it did not
        why = (
            "perhaps as expected, as its logic changed since"
            if key.changed
            else "by the same logic"
        )
        return (
            f"recorded {key.recorded[:SHORT_HASH]}, rebuilt"
            f" {key.rebuilt[:SHORT_HASH]} {why}"
        )
    return key.error


def _image(*, digest: str | None) -> str:
    return "none" if digest is None else digest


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
    text = f"checked at {timestamp(at=output.checked_at)}\n"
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
                (each.asset, each.newest_key, timestamp(at=each.changed_at))
                for each in output.freshness
            ],
        )
    )


def _run_line(*, run: RunRow) -> str:
    started = timestamp(at=run.started_at)
    ended = (
        "not ended" if run.ended_at is None else f"ended {timestamp(at=run.ended_at)}"
    )
    return f"run {run.run}: {run.outcome}, started {started}, {ended}\n"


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
    return ", ".join(check_name(check=check) for check in checks)


def timestamp(*, at: datetime) -> str:
    return f"{at:%Y-%m-%dT%H:%M:%SZ}"


def _table(*, header: Sequence[str], rows: Sequence[Sequence[str]]) -> str:
    # Plain columns, padded to the widest cell; an empty table says so
    if not rows:
        return "none\n"
    shown = [[_terminal(text=cell) for cell in row] for row in (header, *rows)]
    widths = [max(map(len, column)) for column in zip(*shown, strict=True)]
    return "".join(
        GAP.join(
            cell.ljust(width) for cell, width in zip(row, widths, strict=True)
        ).rstrip()
        + "\n"
        for row in shown
    )


def _terminal(*, text: str) -> str:
    # A cell can hold what a source answered, a column name or a parser's
    # error, so a control character is written as its escape: a line break
    # cannot split a row, nor an escape sequence drive the reader's terminal
    return "".join(
        each.encode("unicode_escape").decode("ascii")
        if unicodedata.category(each) in CONTROL
        else each
        for each in text
    )

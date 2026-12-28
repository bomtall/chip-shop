from enum import StrEnum
from typing import TYPE_CHECKING

import marimo as mo

from fryer.run.alert import check_name
from fryer.store.exported import exported
from fryer.ui.html import code, html_table, shown
from fryer.ui.validation import held_views

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.ui.validation import FailingCheck, HeldView
    from fryer.validate.validator import Check


class State(StrEnum):
    # What a failed check does to its key
    HOLDS = "holds it"
    WAIVED = "waived"


def validation_page(*, root: Path) -> mo.Html:
    # root is an access class's tree, read through its ledger export alone,
    # as fryer status reads it
    return mo.md(validation_markdown(views=held_views(exported=exported(root=root))))


def validation_markdown(*, views: tuple[HeldView, ...]) -> str:
    if not views:
        return "# Validation\n\nNo key is held."
    return "\n\n".join(
        [
            "# Validation",
            (
                "Every key held now, as fryer status lists it: each check it"
                " failed, measured against what was expected, and the waiver"
                " entry that would release it."
            ),
            *(_held(view=view) for view in views),
        ]
    )


def _held(*, view: HeldView) -> str:
    held = view.held
    return "\n\n".join(
        [
            f"## {code(text=held.asset)} {shown(text=held.key)}",
            (
                f"Held in run {code(text=held.run)}: its content"
                f" {code(text=held.content_hash)} is kept unpublished."
            ),
            _table(view=view),
            *(_release(failing=failing) for failing in view.failing),
        ]
    )


def _table(*, view: HeldView) -> str:
    return html_table(
        header=("Check", "Measured", "Expected", "Status"),
        rows=[
            *(_row(check=failing.check, state=State.HOLDS) for failing in view.failing),
            *(_row(check=check, state=State.WAIVED) for check in view.waived),
        ],
    )


def _row(*, check: Check, state: State) -> tuple[str, ...]:
    measured = "nothing" if check.measured is None else check.measured
    return (check_name(check=check), measured, check.expected, state)


def _release(*, failing: FailingCheck) -> str:
    given = failing.release
    says = shown(text=given.says)
    if not given.entry:
        return says
    return "\n".join([says, "", "```toml", *given.entry, "```"])

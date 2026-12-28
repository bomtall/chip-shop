from typing import TYPE_CHECKING

import marimo as mo

from fryer.store.exported import exported
from fryer.ui.hash_lookup import MEANINGS, LookupOutcome, lookup
from fryer.ui.html import code, shown

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.ui.hash_lookup import Explained

ASK = (
    "Paste a content hash, raw hash, data id, code, config, environment, inputs"
    " or asset hash, run id, git commit or image digest, whole or its first"
    " characters."
)


def hash_box() -> mo.ui.text:
    return mo.ui.text(label="Hash", placeholder="3fa9c1e27b40", full_width=True)


def lookup_page(*, root: Path, asked: str) -> mo.Html:
    # Read again for each lookup, so a hash the newest export holds is found
    found = lookup(exported=exported(root=root), asked=asked)
    outcome = found.outcome()
    if outcome == LookupOutcome.NOTHING_ASKED:
        return mo.md(ASK)
    if outcome == LookupOutcome.UNKNOWN:
        # What was pasted is in the box above, so it is not drawn again here
        return mo.md("Nothing in the ledger export begins with that.")
    if outcome == LookupOutcome.AMBIGUOUS:
        lines = [
            f"- {code(text=each.value)}: {shown(text=', '.join(each.kinds))}"
            for each in found.found
        ]
        return mo.md(
            "\n".join(
                [
                    f"That begins {len(found.found)} hashes; paste more of it.",
                    "",
                    *lines,
                ]
            )
        )
    return mo.md(_explained(explained=found.found[0]))


def _explained(*, explained: Explained) -> str:
    meanings = [f"- {MEANINGS[kind]}" for kind in explained.kinds]
    # Each place names an asset and key, which a source can name
    places = [f"- {shown(text=place)}" for place in explained.appears]
    return "\n".join(
        [
            f"{code(text=explained.value)} is",
            "",
            *meanings,
            "",
            "It appears as:",
            "",
            *places,
        ]
    )

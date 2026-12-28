from typing import TYPE_CHECKING

import marimo as mo

from fryer.cli.tables import timestamp
from fryer.store.exported import exported
from fryer.ui.html import code, html_table
from fryer.ui.versions import key_versions, versioned_keys

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.store.interface import KeyRef


def key_picker(*, root: Path) -> mo.ui.dropdown:
    # Every key a version is recorded of, in a list a browser draws itself
    options = {
        f"{ref.asset} {ref.key}": ref
        for ref in versioned_keys(exported=exported(root=root))
    }
    return mo.ui.dropdown(
        options=options,
        value=next(iter(options), None),
        label="Asset and key",
    )


def version_page(*, root: Path, ref: KeyRef | None) -> mo.Html:
    # None before any version is recorded, as the picker then offers nothing
    if ref is None:
        return mo.md("# Versions\n\nNo version of any key is recorded yet.")
    found = key_versions(exported=exported(root=root), ref=ref)
    rows = [
        (
            timestamp(at=each.started_at),
            each.run,
            str(each.status),
            each.content_hash,
            each.data_id,
            ", ".join(each.changed),
        )
        for each in found
    ]
    table = html_table(
        header=(
            "Started",
            "Run",
            "Status",
            "Content hash",
            "Data id",
            "Changed since the version before",
        ),
        rows=rows,
    )
    return mo.md(f"# Versions of {code(text=f'{ref.asset} {ref.key}')}\n\n{table}")

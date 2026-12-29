from typing import TYPE_CHECKING

import marimo as mo

from fryer.core.graph import load_graph
from fryer.store.exported import exported
from fryer.ui.html import code, html_table, shown
from fryer.ui.promotion import PromotionState, promotions

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.ui.promotion import AssetPromotion

# A held step the ledger recorded no error for, which the runner never writes
NO_REASON = "no reason recorded"


def promotion_page(*, root: Path, datasets: Path) -> mo.Html:
    # What promotion decided, from the ledger export of root alone; the proof
    # levels are no part of it, so they are read from the declarations now
    graph = load_graph(directory=datasets)
    found = promotions(
        exported=exported(root=root),
        proofs={
            asset: declaration.proof()
            for asset, declaration in graph.declarations.items()
        },
    )
    if not found:
        return mo.md("# Promotion\n\nNo asset has waited for promotion yet.")
    held = [each for each in found if each.state == PromotionState.HELD]
    return mo.vstack(
        [
            mo.md("# Promotion"),
            mo.Html(_table(found=found)),
            *([mo.md(_held(held=held))] if held else []),
        ]
    )


def _table(*, found: tuple[AssetPromotion, ...]) -> str:
    return html_table(
        header=(
            "Asset",
            "State",
            "Decided in",
            "Proof level decided under",
            "Proof level declared now",
            "Rebuilt",
            "Differ",
            "Aliased unrebuilt",
        ),
        rows=[
            (
                each.asset,
                each.state.replace("_", " "),
                "not yet" if each.decided_in is None else each.decided_in,
                _decided_under(promotion=each),
                "not declared" if each.proof is None else each.proof,
                str(each.rebuilt),
                str(each.differ),
                str(each.trusted),
            )
            for each in found
        ],
    )


def _decided_under(*, promotion: AssetPromotion) -> str:
    if promotion.decided_under is not None:
        return promotion.decided_under
    if promotion.decided_in is None:
        return "not yet"
    # The end of a hold decides nothing; a decision before step 7.8b kept none
    return "none recorded"


def _held(*, held: list[AssetPromotion]) -> str:
    # A promote step's reason names keys, which a source can name
    lines = [
        f"- {code(text=each.asset)}: {shown(text=each.reason or NO_REASON)}"
        for each in held
    ]
    return "\n".join(["## Why each is held", "", *lines])

from typing import TYPE_CHECKING

import marimo as mo

from fryer.cli.commands import planned
from fryer.cli.main import DAILY
from fryer.cli.tables import timestamp
from fryer.core.declaration import AssetName
from fryer.core.frozen import FrozenModel
from fryer.run.key_filter import EVERY_KEY
from fryer.run.output import PlanOutput
from fryer.run.status import seen_snapshot
from fryer.store.exported import exported
from fryer.store.interface import KeyRef
from fryer.ui.asset import (
    ProfileGap,
    asset_history,
    asset_names,
    profile_over_time,
)
from fryer.ui.html import code, html_table
from fryer.ui.plan_page import STATES_HEADER, state_counts

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from fryer.cli.machine import Machine
    from fryer.core.ids import ContentHash
    from fryer.run.output import PlannedKey
    from fryer.ui.asset import AssetSnapshot, ProfilePoint

# What a cell shows where the ledger holds nothing to put in it
NOTHING = "nothing"
# The state of a key readers see that the plan does not expect, as of an
# asset no longer declared; it is no planner state, so no run acts on it
NOT_EXPECTED = "not expected"


class AssetChoice(FrozenModel):
    # Worked out once as the page opens, so picking another asset plans
    # nothing again
    plan: PlanOutput
    assets: tuple[AssetName, ...]


def asset_choice(*, root: Path, machine: Machine) -> AssetChoice:
    # The next scheduled run's plan, as the Plan page makes it, so the two
    # pages give each key one state
    plan = planned(machine=machine, root=root, budget=DAILY, asked=EVERY_KEY).output
    return AssetChoice(
        plan=plan, assets=asset_names(plan=plan, exported=exported(root=root))
    )


def asset_picker(*, choice: AssetChoice) -> mo.ui.dropdown:
    return mo.ui.dropdown(
        options=list(choice.assets),
        value=next(iter(choice.assets), None),
        label="Asset",
    )


def asset_page(*, root: Path, choice: AssetChoice, asset: AssetName | None) -> mo.Html:
    # None where nothing is declared or published, as the picker then offers
    # nothing
    if asset is None:
        return mo.md("# Asset\n\nNo asset is declared or published.")
    plan = choice.plan
    known = exported(root=root)
    seen = seen_snapshot(exported=known)
    keys = [each for each in plan.keys if each.asset == asset]
    history = asset_history(exported=known, asset=asset)
    return mo.vstack(
        [
            mo.md(
                f"# Asset {code(text=asset)}\n\nIts keys as the next scheduled run"
                f" would find them, planned at {timestamp(at=plan.planned_at)}."
            ),
            _keys(asset=asset, keys=keys, seen=seen),
            mo.md(
                "## History\n\nEach published snapshot that gave it other keys or"
                " content, oldest first."
            ),
            _history(root=root, history=history),
        ]
    )


def _keys(
    *, asset: AssetName, keys: Sequence[PlannedKey], seen: dict[KeyRef, ContentHash]
) -> mo.Html:
    unexpected = _unexpected(asset=asset, keys=keys, seen=seen)
    if not keys and not unexpected:
        return mo.md("The next run expects no key of it, and readers see none.")
    counts = state_counts(keys=keys)
    if unexpected:
        counts.append((NOT_EXPECTED, str(len(unexpected))))
    return mo.vstack(
        [
            mo.Html(html_table(header=STATES_HEADER, rows=counts)),
            mo.Html(keys_table(asset=asset, keys=keys, seen=seen)),
        ]
    )


def _history(*, root: Path, history: tuple[AssetSnapshot, ...]) -> mo.Html:
    # Its profile over time is of the same snapshots, so it too has none
    if not history:
        return mo.md(
            "No published snapshot has held it, so it has no profile over time."
        )
    return mo.vstack(
        [
            mo.Html(history_table(history=history)),
            mo.md(
                "## Profile over time\n\nAt each snapshot of its history, its rows"
                " and the nulls in each column, summed from the profiles the runs"
                " stored as they judged each key."
            ),
            mo.Html(
                profile_table(points=profile_over_time(root=root, history=history))
            ),
        ]
    )


def _unexpected(
    *, asset: AssetName, keys: Sequence[PlannedKey], seen: dict[KeyRef, ContentHash]
) -> list[KeyRef]:
    # Keys readers see that the plan does not expect, as of a key dropped from
    # the declaration, so the page shows every key readers see
    expected = {KeyRef.of(item=each) for each in keys}
    return sorted(
        (ref for ref in seen if ref.asset == asset and ref not in expected),
        key=lambda ref: ref.key,
    )


def keys_table(
    *, asset: AssetName, keys: Sequence[PlannedKey], seen: dict[KeyRef, ContentHash]
) -> str:
    return html_table(
        header=("Key", "State", "Reason", "Readers see"),
        rows=[
            *(
                (
                    each.key,
                    each.state,
                    each.reason,
                    seen.get(KeyRef.of(item=each), NOTHING),
                )
                for each in keys
            ),
            *(
                (ref.key, NOT_EXPECTED, "the next run does not expect it", seen[ref])
                for ref in _unexpected(asset=asset, keys=keys, seen=seen)
            ),
        ],
    )


def history_table(*, history: Sequence[AssetSnapshot]) -> str:
    return html_table(
        header=(
            "Run",
            "Published",
            "Keys",
            "Added",
            "Changed",
            "Removed",
            "Content hash",
        ),
        rows=[
            (
                each.run,
                timestamp(at=each.published_at),
                str(len(each.keys)),
                ", ".join(each.added),
                ", ".join(each.changed),
                ", ".join(each.removed),
                each.content_hash,
            )
            for each in history
        ],
    )


def profile_table(*, points: Sequence[ProfilePoint]) -> str:
    # A column the asset gained or lost shows where it was in every key, so
    # one schema change reads across the rows
    columns = list(dict.fromkeys(name for each in points for name in each.nulls))
    return html_table(
        header=("Run", "Rows", *(f"Nulls in {name}" for name in columns)),
        rows=[
            (
                each.run,
                each.rows if isinstance(each.rows, ProfileGap) else f"{each.rows:,}",
                *(
                    f"{each.nulls[name]:,}" if name in each.nulls else ""
                    for name in columns
                ),
            )
            for each in points
        ],
    )

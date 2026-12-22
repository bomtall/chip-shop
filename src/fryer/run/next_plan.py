from typing import TYPE_CHECKING

from fryer.run.budget import budgeted
from fryer.run.planner import plan

if TYPE_CHECKING:
    from collections.abc import Mapping
    from datetime import datetime

    from fryer.core.declaration import AssetName
    from fryer.core.keys import ExpectedKey
    from fryer.run.budget import Budget, Plan
    from fryer.run.code import CodeHashes
    from fryer.run.planner import Holdings


def next_plan(
    *,
    planned_at: datetime,
    expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
    hashes: CodeHashes,
    holdings: Holdings,
    budget: Budget,
) -> Plan:
    # The one way a plan is made, so fryer plan shows what fryer run would do
    return budgeted(
        plan=plan(
            planned_at=planned_at,
            expected=expected,
            hashes=hashes.tables,
            holdings=holdings,
            # Nothing is probed yet, so every key counts as offered
            unoffered=frozenset(),
        ),
        expected=expected,
        holdings=holdings,
        budget=budget,
    )

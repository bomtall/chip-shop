from typing import TYPE_CHECKING

from fryer.run.awaiting import awaiting
from fryer.run.budget import budgeted
from fryer.run.planner import plan
from fryer.run.refresh import refreshed

if TYPE_CHECKING:
    from collections.abc import Mapping
    from datetime import datetime

    from fryer.core.declaration import AssetName, ProofLevel
    from fryer.core.keys import ExpectedKey
    from fryer.run.budget import Budget, Plan
    from fryer.run.code import CodeHashes
    from fryer.run.key_filter import KeyFilter
    from fryer.run.planner import Holdings
    from fryer.store.interface import KeyRef


def next_plan(  # noqa: PLR0913 - each is worked out apart, by the run or the CLI
    *,
    planned_at: datetime,
    expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
    hashes: CodeHashes,
    holdings: Holdings,
    changed: Mapping[KeyRef, str],
    budget: Budget,
    asked: KeyFilter,
    proofs: Mapping[AssetName, ProofLevel],
) -> Plan:
    # The one way a plan is made, so fryer plan shows what fryer run would do.
    # changed holds the raw keys probing found changed at their source, and
    # proofs the assets fryer.run.proof found may be proved by less than a
    # full rebuild
    planned = plan(
        planned_at=planned_at,
        expected=expected,
        hashes=hashes.tables,
        holdings=holdings,
        # No source is asked what it offers yet, so every key counts as offered
        unoffered=frozenset(),
        changed=changed,
    )
    fresh = refreshed(
        plan=planned, expected=expected, hashes=hashes.tables, holdings=holdings
    )
    return budgeted(
        plan=planned,
        expected=expected,
        holdings=holdings,
        budget=budget,
        refreshed=fresh,
        waits=awaiting(
            plan=planned,
            expected=expected,
            hashes=hashes.tables,
            holdings=holdings,
            refreshed=fresh,
            proofs=proofs,
        ),
        asked=asked,
    )

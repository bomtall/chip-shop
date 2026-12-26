from typing import TYPE_CHECKING

from fryer.core.declaration import RAW_PREFIX
from fryer.run.logic import logic_changed
from fryer.run.order import WORKED
from fryer.run.output import KeyState
from fryer.store.interface import KeyRef

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import AssetName
    from fryer.core.keys import ExpectedKey
    from fryer.run.output import PlanOutput
    from fryer.run.planner import AssetHashes, Holdings

# A key readers see something under that is in one of these is worked again
# only when the change is upstream data, not code (step 6.4)
_AGAIN = frozenset({KeyState.STALE, KeyState.FAILED})


def refreshed(
    *,
    plan: PlanOutput,
    expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
    hashes: Mapping[AssetName, AssetHashes],
    holdings: Holdings,
) -> frozenset[KeyRef]:
    # The keys readers see something under that change only because the data
    # upstream did: raw whose source changed, and a table key of an asset
    # readers see every key of as built by the code, config and environment of
    # now, every input of which readers see is one of these or settled. A run
    # rebuilds them at once, as the same code on new data has nothing for
    # promotion to judge; any other stale key is rebuilt unpublished, for
    # promotion to compare (fryer.run.awaiting).
    # plan is what fryer.run.planner made of the same expected keys and holdings
    states = {KeyRef(asset=each.asset, key=each.key): each.state for each in plan.keys}
    found: set[KeyRef] = set()
    for asset, keys in expected.items():
        # Built now, a key of an asset readers see any key of as built by other
        # code, config or environment would be new logic beside the old, so
        # none of its keys is refreshed, even one rebuilt to what readers see
        changed = not asset.startswith(RAW_PREFIX) and logic_changed(
            refs=[KeyRef(asset=asset, key=each.key) for each in keys],
            hashes=hashes[asset],
            snapshot=holdings.snapshot,
            versions=holdings.versions,
        )
        for each in keys:
            ref = KeyRef(asset=asset, key=each.key)
            if asset.startswith(RAW_PREFIX):
                if states[ref] == KeyState.STALE:
                    found.add(ref)
                continue
            if changed or states[ref] not in _AGAIN or ref not in holdings.snapshot:
                continue
            reads = [
                KeyRef(asset=read, key=key)
                for read, read_keys in each.reads.items()
                for key in read_keys
            ]
            if all(
                read in found
                or states[read] not in WORKED
                or read not in holdings.snapshot
                for read in reads
            ):
                found.add(ref)
    return frozenset(found)

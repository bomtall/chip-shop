from typing import TYPE_CHECKING

from fryer.core.declaration import RAW_PREFIX
from fryer.run.order import WORKED
from fryer.run.output import KeyState
from fryer.run.planner import AssetHashes
from fryer.store.interface import KeyRef

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import AssetName
    from fryer.core.keys import ExpectedKey
    from fryer.run.output import PlanOutput
    from fryer.run.planner import Holdings
    from fryer.store.ledger_export import VersionRow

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
    # upstream did: raw whose source changed, and a table key built by the code,
    # config and environment of what readers see, every input of which readers
    # see is one of these or settled. A run rebuilds them at once, as the same
    # code on new data has nothing for promotion to judge; any other stale key
    # waits for promotion (phase 7). plan is what fryer.run.planner made of the
    # same expected keys and holdings
    states = {KeyRef(asset=each.asset, key=each.key): each.state for each in plan.keys}
    found: set[KeyRef] = set()
    for asset, keys in expected.items():
        for each in keys:
            ref = KeyRef(asset=asset, key=each.key)
            if asset.startswith(RAW_PREFIX):
                if states[ref] == KeyState.STALE:
                    found.add(ref)
                continue
            if states[ref] not in _AGAIN or ref not in holdings.snapshot:
                continue
            reads = [
                KeyRef(asset=read, key=key)
                for read, read_keys in each.reads.items()
                for key in read_keys
            ]
            if _same_code(ref=ref, hashes=hashes[asset], holdings=holdings) and all(
                read in found
                or states[read] not in WORKED
                or read not in holdings.snapshot
                for read in reads
            ):
                found.add(ref)
    return frozenset(found)


def _same_code(*, ref: KeyRef, hashes: AssetHashes, holdings: Holdings) -> bool:
    # Whether a version of what readers see was built as the key is built now
    held = holdings.snapshot[ref]
    return any(
        _hashes_of(version=version) == hashes
        for version in holdings.versions
        if KeyRef(asset=version.asset, key=version.key) == ref
        and version.content_hash == held
    )


def _hashes_of(*, version: VersionRow) -> AssetHashes:
    return AssetHashes(
        code_hash=version.code_hash,
        config_hash=version.config_hash,
        environment_hash=version.environment_hash,
    )

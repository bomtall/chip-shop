from typing import TYPE_CHECKING

from fryer.core.data_id import data_id
from fryer.core.declaration import RAW_PREFIX, ProofLevel
from fryer.core.frozen import FrozenModel
from fryer.run.logic import logic_changed
from fryer.run.order import WORKED
from fryer.run.planner import data_id_parts
from fryer.run.proof import trusted
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import VersionStatus

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import AssetName
    from fryer.core.ids import ContentHash, DataId
    from fryer.core.keys import ExpectedKey
    from fryer.run.output import PlanOutput
    from fryer.run.planner import AssetHashes, Holdings


class Awaiting(FrozenModel):
    # Keys readers see something under whose next version they see only once
    # promotion (step 7.3) moves its asset, so the run leaves them as they are.
    # Rebuilt, or to be rebuilt, unpublished, and compared with what readers
    # see: a change of logic, not of data alone
    rebuilt: frozenset[KeyRef]
    # Keys readers see nothing under, of an asset whose logic changed: built
    # now, but published only with the rest of the asset, so readers never see
    # it part old logic and part new
    withheld: frozenset[KeyRef]
    # Each key that reads one of these, with the first it reads: built now it
    # would read what promotion is about to replace, so it waits
    behind: dict[KeyRef, KeyRef]
    # Keys readers see whose asset's proof level rebuilds other keys, or none,
    # each with the level: left as readers see them, to be aliased once the
    # keys rebuilt come out as readers see them (step 7.4)
    trusted: dict[KeyRef, ProofLevel]
    # Keys with a version waiting for the rest of its asset. Not one a later
    # change of code, config or environment superseded: under a data id the key
    # no longer has, it is never published, so moves nothing. Nor a new key of
    # an asset readers now see all of as built now, which is published at once
    pending: frozenset[KeyRef]


def awaiting(  # noqa: PLR0913 - as next_plan passes them on
    *,
    plan: PlanOutput,
    expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
    hashes: Mapping[AssetName, AssetHashes],
    holdings: Holdings,
    refreshed: frozenset[KeyRef],
    proofs: Mapping[AssetName, ProofLevel],
) -> Awaiting:
    # plan is what fryer.run.planner made of the same expected keys and
    # holdings, refreshed what fryer.run.refresh found changed upstream, and
    # proofs what fryer.run.proof found may be proved by less than a rebuild.
    # expected lists inputs before what reads them, so what waits carries down
    states = {KeyRef(asset=each.asset, key=each.key): each.state for each in plan.keys}
    current = current_data_ids(
        expected=expected, hashes=hashes, snapshot=holdings.snapshot
    )
    reading = {
        KeyRef(asset=asset, key=each.key): _reads(each=each)
        for asset, keys in expected.items()
        for each in keys
    }
    # Nor is a key trusted that reads raw this run refetches: readers would be
    # told it was built from data it never read, so it is rebuilt from the new
    left = {
        ref: level
        for ref, level in trusted(
            expected=expected,
            hashes=hashes,
            snapshot=holdings.snapshot,
            versions=holdings.versions,
            current=current,
            proofs=proofs,
        ).items()
        if not any(read in refreshed for read in reading[ref])
    }
    rebuilt: set[KeyRef] = set()
    withheld: set[KeyRef] = set()
    behind: dict[KeyRef, KeyRef] = {}
    # Raw is never rebuilt: what changes it is its source, which probing finds
    moving = {
        asset
        for asset, keys in expected.items()
        if not asset.startswith(RAW_PREFIX)
        and logic_changed(
            refs=[KeyRef(asset=asset, key=each.key) for each in keys],
            hashes=hashes[asset],
            snapshot=holdings.snapshot,
            versions=holdings.versions,
        )
    }
    for asset, keys in expected.items():
        if asset.startswith(RAW_PREFIX):
            continue
        for each in keys:
            ref = KeyRef(asset=asset, key=each.key)
            if ref not in holdings.snapshot:
                if asset in moving:
                    withheld.add(ref)
                continue
            first = next(
                (
                    read
                    for read in _reads(each=each)
                    if read in rebuilt
                    or read in withheld
                    or read in behind
                    or read in left
                ),
                None,
            )
            if first is not None:
                behind[ref] = first
            elif ref in left:
                continue
            elif (states[ref] in WORKED and ref not in refreshed) or _pending(
                ref=ref, now=current.get(ref), holdings=holdings
            ):
                rebuilt.add(ref)
    return Awaiting(
        rebuilt=frozenset(rebuilt),
        withheld=frozenset(withheld),
        behind=behind,
        trusted={ref: level for ref, level in left.items() if ref not in behind},
        pending=frozenset(
            ref
            for ref, version in (
                (KeyRef(asset=version.asset, key=version.key), version)
                for version in holdings.versions
                if version.status == VersionStatus.PENDING
            )
            # Raw, or a key not every input of which readers see, has no data
            # id to be superseded by
            if (ref not in current or version.data_id == current[ref])
            # A new key of an asset whose logic no longer changed waits for
            # nothing: the planner has it taken up and published
            and not _released(ref=ref, moving=moving, snapshot=holdings.snapshot)
        ),
    )


def current_data_ids(
    *,
    expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
    hashes: Mapping[AssetName, AssetHashes],
    snapshot: Mapping[KeyRef, ContentHash],
) -> dict[KeyRef, DataId]:
    # The data id each table key is built under now, from what readers see of
    # its inputs; none for one with an input they see nothing under
    return {
        KeyRef(asset=asset, key=each.key): data_id(
            parts=data_id_parts(
                reads=each.reads, hashes=hashes[asset], snapshot=snapshot
            )
        )
        for asset, keys in expected.items()
        if not asset.startswith(RAW_PREFIX)
        for each in keys
        if all(read in snapshot for read in _reads(each=each))
    }


def _released(
    *, ref: KeyRef, moving: set[AssetName], snapshot: Mapping[KeyRef, ContentHash]
) -> bool:
    return (
        not ref.asset.startswith(RAW_PREFIX)
        and ref not in snapshot
        and ref.asset not in moving
    )


def _reads(*, each: ExpectedKey) -> list[KeyRef]:
    return [
        KeyRef(asset=read, key=key)
        for read, read_keys in each.reads.items()
        for key in read_keys
    ]


def _pending(*, ref: KeyRef, now: DataId | None, holdings: Holdings) -> bool:
    # Rebuilt by an earlier run under the data id it has now, to other content
    # than readers see, and waiting for promotion since
    return any(
        KeyRef(asset=version.asset, key=version.key) == ref
        and version.status == VersionStatus.PENDING
        and version.data_id == now
        and version.content_hash != holdings.snapshot[ref]
        for version in holdings.versions
    )

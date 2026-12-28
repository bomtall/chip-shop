from typing import TYPE_CHECKING

from fryer.core.declaration import RAW_PREFIX
from fryer.store.interface import KeyRef

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from fryer.core.declaration import AssetName
    from fryer.core.ids import ContentHash
    from fryer.core.keys import ExpectedKey
    from fryer.run.planner import AssetHashes
    from fryer.store.ledger_export import VersionRow


def same_code(
    *,
    ref: KeyRef,
    hashes: AssetHashes,
    held: ContentHash,
    versions: Iterable[VersionRow],
) -> bool:
    # Whether a version of held, what readers see under the key, was built as
    # the key is built now, so a change in it is of data alone
    return any(
        version.code_hash == hashes.code_hash
        and version.config_hash == hashes.config_hash
        and version.environment_hash == hashes.environment_hash
        for version in versions
        if KeyRef.of(item=version) == ref and version.content_hash == held
    )


def logic_changed(
    *,
    refs: Iterable[KeyRef],
    hashes: AssetHashes,
    snapshot: Mapping[KeyRef, ContentHash],
    versions: Sequence[VersionRow],
) -> bool:
    # Whether readers see any of an asset's keys, refs, as built by other code,
    # config or environment than it is built by now: a key built now would be
    # of new logic beside the old. A key rebuilt to what readers see counts as
    # built now, as its version under today's hashes holds the same content
    return bool(
        changed_keys(refs=refs, hashes=hashes, snapshot=snapshot, versions=versions)
    )


def moving_assets(
    *,
    expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
    hashes: Mapping[AssetName, AssetHashes],
    snapshot: Mapping[KeyRef, ContentHash],
    versions: Sequence[VersionRow],
) -> frozenset[AssetName]:
    # The table assets whose logic changed, judged by every expected key of
    # each; raw is never rebuilt, as what changes it is its source, which
    # probing finds
    return frozenset(
        asset
        for asset, keys in expected.items()
        if not asset.startswith(RAW_PREFIX)
        and logic_changed(
            refs=[KeyRef(asset=asset, key=each.key) for each in keys],
            hashes=hashes[asset],
            snapshot=snapshot,
            versions=versions,
        )
    )


def changed_keys(
    *,
    refs: Iterable[KeyRef],
    hashes: AssetHashes,
    snapshot: Mapping[KeyRef, ContentHash],
    versions: Sequence[VersionRow],
) -> list[KeyRef]:
    # Those of refs readers see as built by other code, config or environment
    # than now, in the order given
    return [
        ref
        for ref in refs
        if ref in snapshot
        and not same_code(ref=ref, hashes=hashes, held=snapshot[ref], versions=versions)
    ]

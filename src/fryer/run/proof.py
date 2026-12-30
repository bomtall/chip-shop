import hashlib
from typing import TYPE_CHECKING

from fryer.core.data_id import data_id
from fryer.core.declaration import RAW_PREFIX, ProofKind, ProofLevel
from fryer.run.declared import unchanged
from fryer.run.logic import changed_keys
from fryer.run.planner import data_id_parts
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import InputRow, VersionRow, VersionStatus

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.core.declaration import AssetName, Declaration
    from fryer.core.ids import ContentHash, DataId, RunId
    from fryer.core.keys import ExpectedKey
    from fryer.run.declared import Goldens
    from fryer.run.planner import AssetHashes
    from fryer.store.ledger_export import Row, RunRow

# What an asset proofs() gives no level for is rebuilt under, whatever its own
IN_FULL = ProofLevel(kind=ProofKind.FULL, keys=None)


def proofs(  # noqa: PLR0913 - what the ledger holds, and the goldens to read
    *,
    declarations: Mapping[AssetName, Declaration],
    expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
    hashes: Mapping[AssetName, AssetHashes],
    snapshot: Mapping[KeyRef, ContentHash],
    versions: Sequence[VersionRow],
    runs: Sequence[RunRow],
    goldens: Goldens,
) -> dict[AssetName, ProofLevel]:
    """Give each table asset whose change of logic a partial rebuild may prove.

    That is one declared with a proof level weaker than full, whose goldens
    say its change changes nothing (fryer.run.declared.unchanged). Any other
    asset is rebuilt in full: a declared change is promoted, which publishes
    every key as built now, so every key is rebuilt for it.
    """
    found: dict[AssetName, ProofLevel] = {}
    for asset, keys in expected.items():
        if asset.startswith(RAW_PREFIX):
            continue
        level = declarations[asset].proof()
        if level.kind == ProofKind.FULL:
            continue
        changed = changed_keys(
            refs=[KeyRef(asset=asset, key=each.key) for each in keys],
            hashes=hashes[asset],
            snapshot=snapshot,
            versions=versions,
        )
        if changed and unchanged(
            asset=asset,
            changed=changed,
            snapshot=snapshot,
            versions=versions,
            runs=runs,
            goldens=goldens,
        ):
            found[asset] = level
    return found


def trusted(  # noqa: PLR0913 - what a plan is judged against, and the proofs
    *,
    expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
    hashes: Mapping[AssetName, AssetHashes],
    snapshot: Mapping[KeyRef, ContentHash],
    versions: Sequence[VersionRow],
    current: Mapping[KeyRef, DataId],
    proofs: Mapping[AssetName, ProofLevel],
) -> dict[KeyRef, ProofLevel]:
    # The keys readers see as built by other logic than now that a proof level
    # leaves unrebuilt, each with the level: aliased, with no rebuild, once the
    # keys it does rebuild come out as readers see them. None of one with an
    # input readers see nothing under, which has no data id to alias, nor of
    # one whose inputs moved since what readers see of it was built: its alias
    # would say it was built from inputs it never read, so it is rebuilt
    found: dict[KeyRef, ProofLevel] = {}
    for asset, level in proofs.items():
        keys = {
            KeyRef(asset=asset, key=each.key): each
            for each in expected[asset]
            if KeyRef(asset=asset, key=each.key) in snapshot
        }
        proving = proved(keys=list(keys), hashes=hashes[asset], level=level)
        found.update(
            dict.fromkeys(
                (
                    ref
                    for ref in changed_keys(
                        refs=keys,
                        hashes=hashes[asset],
                        snapshot=snapshot,
                        versions=versions,
                    )
                    if ref not in proving
                    and ref in current
                    and _built_from(
                        ref=ref,
                        expected=keys[ref],
                        hashes=hashes[asset],
                        snapshot=snapshot,
                        versions=versions,
                    )
                ),
                level,
            )
        )
    return found


def _built_from(
    *,
    ref: KeyRef,
    expected: ExpectedKey,
    hashes: AssetHashes,
    snapshot: Mapping[KeyRef, ContentHash],
    versions: Sequence[VersionRow],
) -> bool:
    # Whether a version of what readers see under the key read the inputs
    # readers see now, so all that changed for it is logic
    now = data_id_parts(
        reads=expected.reads, hashes=hashes, snapshot=snapshot
    ).inputs_hash
    return any(
        version.inputs_hash == now
        for version in versions
        if KeyRef.of(item=version) == ref and version.content_hash == snapshot[ref]
    )


def proved(
    *, keys: Sequence[KeyRef], hashes: AssetHashes, level: ProofLevel
) -> frozenset[KeyRef]:
    # The keys readers see of an asset that a proof level rebuilds. keys:N
    # takes the N whose hash with the logic now is least: chosen as if at
    # random, so each change proves itself on other keys, but the same each
    # run, so the keys one run rebuilt are not passed over for others by the next
    if level.kind == ProofKind.EXAMPLES:
        return frozenset()
    if level.keys is None:
        return frozenset(keys)
    logic = f"{hashes.code_hash}\n{hashes.config_hash}\n{hashes.environment_hash}"

    def drawn(ref: KeyRef) -> str:
        return hashlib.sha256(f"{logic}\n{ref.key}".encode()).hexdigest()

    return frozenset(sorted(keys, key=drawn)[: level.keys])


def aliased_unrebuilt(  # noqa: PLR0913 - one version, whole
    *,
    run: RunId,
    ref: KeyRef,
    expected: ExpectedKey,
    hashes: AssetHashes,
    snapshot: Mapping[KeyRef, ContentHash],
    size: int,
) -> list[Row]:
    # A key a proof level trusted, as an alias records it: the data id it has
    # now, from what readers see of its inputs, against the object readers see
    parts = data_id_parts(reads=expected.reads, hashes=hashes, snapshot=snapshot)
    now = data_id(parts=parts)
    return [
        VersionRow(
            run=run,
            asset=ref.asset,
            key=ref.key,
            content_hash=snapshot[ref],
            data_id=now,
            **parts.model_dump(),
            bytes=size,
            status=VersionStatus.ALIASED,
        ),
        *(
            InputRow(
                data_id=now,
                input_asset=read.asset,
                input_key=read.key,
                input_content_hash=snapshot[read],
            )
            for read in KeyRef.all_of(reads=expected.reads)
        ),
    ]

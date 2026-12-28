import tempfile
from pathlib import Path
from typing import TYPE_CHECKING

from fryer.core.data_id import inputs_hash
from fryer.core.declaration import RAW_PREFIX, AssetName, Key
from fryer.core.problems import listed
from fryer.run.build import build_key
from fryer.run.code import code_hashes, derived_build, table_of
from fryer.run.derived import derive_key, input_frames
from fryer.run.output import (
    Differed,
    LogicPart,
    Matched,
    Reproduced,
    Unbuilt,
    VerifiedKey,
    VerifyOutput,
)
from fryer.run.planner import AssetHashes
from fryer.run.runner import BUILD_ERRORS
from fryer.store.disk import DiskStore

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from datetime import datetime

    from fryer.core.declaration import Declaration
    from fryer.core.graph import Graph
    from fryer.core.ids import ContentHash, DataId, RunId
    from fryer.run.code import Code
    from fryer.store.exported import Exported
    from fryer.store.ledger_export import InputRow, RunRow, VersionRow

# What a key reads, as a run builds it: by asset, each key's content
type Reads = dict[AssetName, dict[Key, ContentHash]]


class VerifyError(Exception):
    pass


def verify(  # noqa: PLR0913 - each is what a rebuild reads, or where it goes
    *,
    run: RunId,
    exported: Exported,
    store: DiskStore,
    graph: Graph,
    code: Code,
    scratch: Path,
    verified_at: datetime,
) -> VerifyOutput:
    """Rebuild every version a run recorded, from the inputs it recorded.

    Built with the code now into scratch, a store of its own that is never
    published, so readers see nothing of it, and compared with the content hash
    the run recorded, key by key. Refused, before anything is built, where an
    input the run read is no longer in the store.
    """
    recorded = _recorded_run(run=run, exported=exported)
    versions = [each for each in exported.versions if each.run == run]
    reads = {
        each.data_id: _reads(version=each, inputs=exported.inputs) for each in versions
    }
    _refuse_gone(versions=versions, reads=reads, store=store)
    declared = {each.asset for each in versions if each.asset in graph.declarations}
    hashes = code_hashes(graph=graph, code=code, assets=sorted(declared)).tables
    keys: list[VerifiedKey] = []
    for version in versions:
        declaration = graph.declarations.get(version.asset)
        if declaration is None:
            keys.append(
                _unbuilt(
                    version=version,
                    changed=(),
                    error=f"{version.asset} is no longer declared",
                )
            )
            continue
        changed = _changed(version=version, now=hashes[version.asset])
        try:
            rebuilt = _rebuilt(
                version=version,
                declaration=declaration,
                reads=reads[version.data_id],
                store=store,
                scratch=scratch,
            )
        except BUILD_ERRORS as error:
            keys.append(_unbuilt(version=version, changed=changed, error=str(error)))
            continue
        keys.append(_compared(version=version, changed=changed, rebuilt=rebuilt))
    return VerifyOutput(
        verified_at=verified_at,
        run=recorded,
        head=code.git_sha,
        dirty=code.git_dirty,
        image_digest=code.image_digest,
        keys=tuple(keys),
    )


def _recorded_run(*, run: RunId, exported: Exported) -> RunRow:
    found = [each for each in exported.runs if each.run == run]
    if not found:
        msg = f"no run {run} is in the ledger's newest export"
        raise VerifyError(msg)
    return found[0]


def _reads(*, version: VersionRow, inputs: Sequence[InputRow]) -> Reads:
    # In the order recorded, which is the order the run read them in
    reads: Reads = {}
    for each in inputs:
        if each.data_id == version.data_id:
            reads.setdefault(each.input_asset, {})[each.input_key] = (
                each.input_content_hash
            )
    # The inputs are part of what the data id hashes, so ones that do not hash
    # to its inputs hash are not what the key was built from
    if inputs_hash(inputs=reads) != version.inputs_hash:
        msg = (
            f"the inputs recorded for {version.asset} {version.key} in run"
            f" {version.run} are not those its data id was worked out from"
        )
        raise VerifyError(msg)
    return reads


def _refuse_gone(
    *,
    versions: Sequence[VersionRow],
    reads: Mapping[DataId, Reads],
    store: DiskStore,
) -> None:
    gone = sorted(
        {
            f"{asset} {key} ({content})"
            for version in versions
            for asset, keys in reads[version.data_id].items()
            for key, content in keys.items()
            if not store.holds(content=content)
        }
    )
    if gone:
        heading = f"what run {versions[0].run} read is no longer in the store"
        raise VerifyError(listed(heading=heading, problems=gone))


def _changed(*, version: VersionRow, now: AssetHashes) -> tuple[LogicPart, ...]:
    # The parts of the data id the run built under that differ now, so a key
    # rebuilt to other content can be told from one that should not have been
    then = AssetHashes(
        code_hash=version.code_hash,
        config_hash=version.config_hash,
        environment_hash=version.environment_hash,
    )
    return now.changed_from(then=then)


def _rebuilt(
    *,
    version: VersionRow,
    declaration: Declaration,
    reads: Reads,
    store: DiskStore,
    scratch: Path,
) -> ContentHash:
    # Each key into a store of its own, removed once hashed, so a long run's
    # rebuilds are never all on disk at once
    table = table_of(declaration=declaration)
    with tempfile.TemporaryDirectory(dir=scratch) as folder:
        into = DiskStore(location=Path(folder))
        if declaration.source is None:
            return derive_key(
                store=into,
                build=derived_build(declaration=declaration),
                table=table,
                inputs=input_frames(store=store, reads=reads),
            )
        return build_key(
            store=store,
            into=into,
            source=declaration.source,
            table=table,
            key=version.key,
            raw=reads[f"{RAW_PREFIX}{version.asset}"][version.key],
            work=Path(folder),
        )


def _compared(
    *, version: VersionRow, changed: tuple[LogicPart, ...], rebuilt: ContentHash
) -> VerifiedKey:
    if rebuilt == version.content_hash:
        return Matched(
            asset=version.asset,
            key=version.key,
            outcome=Reproduced.MATCHED,
            data_id=version.data_id,
            recorded=version.content_hash,
            changed=changed,
        )
    return Differed(
        asset=version.asset,
        key=version.key,
        outcome=Reproduced.DIFFERED,
        data_id=version.data_id,
        recorded=version.content_hash,
        changed=changed,
        rebuilt=rebuilt,
    )


def _unbuilt(
    *, version: VersionRow, changed: tuple[LogicPart, ...], error: str
) -> VerifiedKey:
    return Unbuilt(
        asset=version.asset,
        key=version.key,
        outcome=Reproduced.UNBUILT,
        data_id=version.data_id,
        recorded=version.content_hash,
        changed=changed,
        error=error,
    )

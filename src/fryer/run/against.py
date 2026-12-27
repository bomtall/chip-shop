import hashlib
from pathlib import PurePosixPath
from typing import TYPE_CHECKING

from fryer.core.code_hash import CodeHashError, reached_code
from fryer.core.data_id import config_hash
from fryer.core.declaration import (
    RAW_PREFIX,
    AssetName,
    Declaration,
    Key,
    ProofKind,
    ProofLevel,
)
from fryer.core.fetch_pattern import FetchPattern
from fryer.core.frozen import FrozenModel
from fryer.core.golden import Golden, golden_path
from fryer.core.ids import Digest
from fryer.run.code import UnsupportedError, code_hashes
from fryer.run.output import AgainstOutput, AssetChange, Expected, LogicPart, Rebuilds
from fryer.run.patterns import Pattern
from fryer.run.planner import AssetHashes, data_id_parts

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from fryer.core.graph import Graph
    from fryer.run.code import Code
    from fryer.run.declared import Goldens

# What works a data id out of the code and the declarations, within the
# source folder: the code hash, the config hash and the parts a data id is made
# of, which code hashes each table asset and which build module each pattern
# names. Both commits are hashed by the code now, so where these differ
# production compares hashes worked out another way, which this cannot see.
# By their bytes, as the code hash refuses to follow the code hash itself
HASHING = tuple(
    PurePosixPath(*module.split(".")).with_suffix(".py")
    for module in sorted(
        {
            reached_code.__module__,
            config_hash.__module__,
            Declaration.__module__,
            code_hashes.__module__,
            Pattern.__module__,
            FetchPattern.__module__,
            data_id_parts.__module__,
        }
    )
)


class Declared(FrozenModel):
    # A table asset as one commit declares it
    # None where the code now cannot hash the asset's code at that commit, as
    # when a module it names is not in that commit's tree
    hashes: AssetHashes | None
    unhashed: str | None
    golden: Golden | None
    # The proof level its declaration gives, which says how much of it a
    # change of logic rebuilds
    proof: ProofLevel


class Commit(FrozenModel):
    sha: str
    dirty: bool
    tables: dict[AssetName, Declared]
    # What each asset reads, raw assets included, upstream before downstream
    inputs: dict[AssetName, tuple[AssetName, ...]]
    hashing: Digest


def declared_at(
    *, graph: Graph, code: Code, goldens: Goldens, commit: str | None
) -> Commit:
    # commit None is the checkout as it is now, uncommitted changes too
    tables: dict[AssetName, Declared] = {}
    for asset in graph.inputs:
        if asset.startswith(RAW_PREFIX):
            continue
        declaration = graph.declarations[asset]
        golden = (
            goldens.now(asset=asset)
            if commit is None
            else goldens.at(commit=commit, asset=asset)
        )
        try:
            hashes = code_hashes(graph=graph, code=code, assets=(asset,)).tables[asset]
        except (CodeHashError, UnsupportedError) as error:
            # Now, as fryer plan does, it is refused; at another commit it is
            # code that moved, which the hash says changed
            if commit is None:
                raise
            tables[asset] = Declared(
                hashes=None,
                unhashed=str(error),
                golden=golden,
                proof=declaration.proof(),
            )
            continue
        tables[asset] = Declared(
            hashes=hashes, unhashed=None, golden=golden, proof=declaration.proof()
        )
    return Commit(
        sha=code.git_sha,
        dirty=code.git_dirty,
        tables=tables,
        inputs=graph.inputs,
        hashing=_hashing(source=code.source),
    )


def _hashing(*, source: Path) -> str:
    digest = hashlib.sha256()
    for path in HASHING:
        file = source / path
        # A file the commit does not hold differs from one it does
        held = file.read_bytes() if file.is_file() else b""
        digest.update(f"{path}\n{hashlib.sha256(held).hexdigest()}\n".encode())
    return digest.hexdigest()


def against(*, ref: str, now: Commit, then: Commit) -> AgainstOutput:
    """Say what production would rebuild once now replaces then.

    Worked out from code alone, with no space: an asset whose code, config or
    environment hash changed has its keys rebuilt and compared, then aliased,
    promoted or held as step 7.3 decides, by whether its golden file changed.
    """
    changes = {
        asset: _change(asset=asset, ref=ref, now=now, then=then)
        for asset in sorted({*now.tables, *then.tables})
    }
    moving = {
        asset
        for asset, change in changes.items()
        if change.expected in {Expected.ALIAS_OR_HOLD, Expected.PROMOTE}
    }
    return AgainstOutput(
        against=ref,
        commit=then.sha,
        head=now.sha,
        dirty=now.dirty,
        hashing_changed=now.hashing != then.hashing,
        assets=tuple(
            _with_upstream(
                change=change,
                upstream=_upstream(asset=asset, inputs=now.inputs, moving=moving),
            )
            for asset, change in changes.items()
        ),
    )


def _change(*, asset: AssetName, ref: str, now: Commit, then: Commit) -> AssetChange:
    if asset not in then.tables:
        return _unpaired(
            asset=asset,
            expected=Expected.ADDED,
            declared=now.tables[asset],
            reason=f"not declared at {ref}: its keys are built new, with nothing"
            " to promote",
        )
    if asset not in now.tables:
        return _unpaired(
            asset=asset,
            expected=Expected.REMOVED,
            declared=then.tables[asset],
            reason=f"declared at {ref}, and not now: nothing builds it",
        )
    current, before = now.tables[asset], then.tables[asset]
    changed = _changed(now=current.hashes, then=before.hashes)
    golden = _golden_keys(now=current.golden, then=before.golden)
    expected = _expected(changed=changed, golden=golden)
    return AssetChange(
        asset=asset,
        expected=expected,
        changed=changed,
        golden_keys=golden,
        upstream=(),
        proof=current.proof.named(),
        rebuilds=_rebuilds(expected=expected, proof=current.proof),
        reason=_reason(
            asset=asset,
            ref=ref,
            changed=changed,
            golden=golden,
            before=before,
            proof=current.proof,
        ),
    )


def _unpaired(
    *, asset: AssetName, expected: Expected, declared: Declared, reason: str
) -> AssetChange:
    return AssetChange(
        asset=asset,
        expected=expected,
        changed=(),
        golden_keys=(),
        upstream=(),
        proof=declared.proof.named(),
        rebuilds=Rebuilds.EVERY_KEY if expected == Expected.ADDED else Rebuilds.NOTHING,
        reason=reason,
    )


def _changed(
    *, now: AssetHashes | None, then: AssetHashes | None
) -> tuple[LogicPart, ...]:
    if now is None or then is None:
        return (LogicPart.CODE,)
    return tuple(
        LogicPart(name.removesuffix("_hash"))
        for name in AssetHashes.model_fields
        if getattr(now, name) != getattr(then, name)
    )


def _golden_keys(*, now: Golden | None, then: Golden | None) -> tuple[Key, ...]:
    # Each key added, dropped or given another hash: any of them is a reviewed
    # diff to the file, so declares a change, as fryer.run.declared reads it
    held = {} if now is None else now.content
    before = {} if then is None else then.content
    return tuple(
        sorted(key for key in {*held, *before} if held.get(key) != before.get(key))
    )


def _expected(*, changed: tuple[LogicPart, ...], golden: tuple[Key, ...]) -> Expected:
    if not changed:
        return Expected.UNCHANGED
    return Expected.PROMOTE if golden else Expected.ALIAS_OR_HOLD


def _rebuilds(*, expected: Expected, proof: ProofLevel) -> Rebuilds:
    # As fryer.run.proof decides: a level weaker than full proves only a
    # change its golden does not declare, as a promotion publishes every key
    # as built now, so every key is rebuilt for it
    if expected == Expected.UNCHANGED:
        return Rebuilds.NOTHING
    if expected != Expected.ALIAS_OR_HOLD or proof.kind == ProofKind.FULL:
        return Rebuilds.EVERY_KEY
    return Rebuilds.DRAWN_KEYS if proof.kind == ProofKind.KEYS else Rebuilds.NO_KEY


def _reason(  # noqa: PLR0913 - what the reason is said from
    *,
    asset: AssetName,
    ref: str,
    changed: tuple[LogicPart, ...],
    golden: tuple[Key, ...],
    before: Declared,
    proof: ProofLevel,
) -> str:
    path = golden_path(asset=asset)
    keys = ", ".join(golden)
    if not changed:
        rebuilt = "same code, config and environment: nothing rebuilds"
        return rebuilt if not golden else f"{rebuilt}, though {path} changed for {keys}"
    what = f"{', '.join(changed)} changed"
    if before.unhashed is not None:
        what += f", as its code at {ref} cannot be hashed now: {before.unhashed}"
    if golden:
        return (
            f"{what}; {path} changed for {keys}, which declares it, so each key"
            " rebuilt to other content is promoted, with the rest of the asset"
        )
    if proof.kind == ProofKind.FULL:
        return (
            f"{what}; {path} is unchanged, so the asset aliases if every key"
            " rebuilds as readers see it, and holds whole if one differs, as"
            " nothing declares it"
        )
    # A level weaker than full still rebuilds such a key, as an alias of it
    # would name inputs it never read
    moved = "any key whose inputs moved since it was built"
    if proof.kind == ProofKind.EXAMPLES:
        return (
            f"{what}; {path} is unchanged, which {proof.named()} takes as proof:"
            f" no key is rebuilt but {moved}, and the rest alias unrebuilt"
        )
    return (
        f"{what}; {path} is unchanged, so {proof.named()} rebuilds {proof.keys}"
        f" of its keys drawn by the new logic, and {moved}; the rest alias"
        " unrebuilt if those rebuild as readers see them, and the asset holds"
        " whole if one differs, as nothing declares it"
    )


def _upstream(
    *,
    asset: AssetName,
    inputs: Mapping[AssetName, tuple[AssetName, ...]],
    moving: set[AssetName],
) -> tuple[AssetName, ...]:
    # The table assets it reads, directly or through others, raw ones too, whose
    # logic changes: a key of one promoted to other content is new data to it
    found: set[AssetName] = set()
    waiting = list(inputs[asset]) if asset in inputs else []
    while waiting:
        read = waiting.pop()
        if read in found:
            continue
        found.add(read)
        waiting += inputs[read]
    return tuple(sorted(found & moving))


def _with_upstream(
    *, change: AssetChange, upstream: tuple[AssetName, ...]
) -> AssetChange:
    if not upstream:
        return change
    return change.model_copy(
        update={
            "upstream": upstream,
            "reason": f"{change.reason}; reads {', '.join(upstream)}, whose logic"
            " changes, so a key of it promoted to other content rebuilds what"
            " reads it, as new data",
        }
    )

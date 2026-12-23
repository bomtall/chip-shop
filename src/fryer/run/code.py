from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import Field

from fryer.core.code_hash import reached_code
from fryer.core.data_id import config_hash
from fryer.core.declaration import RAW_PREFIX, AssetName, Declaration, Source, Table
from fryer.core.fetch_pattern import FetchPattern
from fryer.core.frozen import FrozenModel
from fryer.core.ids import Digest
from fryer.run.patterns import PATTERNS, Pattern
from fryer.run.planner import AssetHashes

if TYPE_CHECKING:
    from collections.abc import Iterable

    from fryer.core.graph import Graph


class Code(FrozenModel):
    # The code a run runs, worked out once before it: the folder holding the
    # fryer package, read as source for the code hashes; the environment's hash;
    # and how to check out and run the same code again
    source: Path
    environment_hash: Digest
    git_sha: str = Field(min_length=1)
    # Built from uncommitted code, which only a personal or shared space allows
    git_dirty: bool
    # None outside the image, as on a developer machine
    image_digest: str | None


class CodeHashes(FrozenModel):
    # Each table asset's shared data id parts, and the hash of each raw asset's
    # fetch code, which the ledger keeps as provenance
    tables: dict[AssetName, AssetHashes]
    fetches: dict[AssetName, Digest]


class UnsupportedError(Exception):
    pass


def code_hashes(*, graph: Graph, code: Code, assets: Iterable[AssetName]) -> CodeHashes:
    # Refuses, before anything is fetched, what the runner cannot run yet
    tables: dict[str, AssetHashes] = {}
    fetches: dict[str, str] = {}
    for asset in assets:
        declaration = graph.declarations[asset.removeprefix(RAW_PREFIX)]
        if asset.startswith(RAW_PREFIX):
            fetches[asset] = _fetch_hash(
                asset=asset, declaration=declaration, code=code
            )
        else:
            tables[asset] = _table_hashes(
                asset=asset, declaration=declaration, code=code
            )
    return CodeHashes(tables=tables, fetches=fetches)


def source_of(*, declaration: Declaration) -> Source:
    # A raw asset is made only by a declaration with a source
    if declaration.source is None:
        msg = f"{declaration.name} has no source to fetch from"
        raise UnsupportedError(msg)
    return declaration.source


def table_of(*, declaration: Declaration) -> Table:
    # A table asset is made only by a declaration with a table
    if declaration.table is None:
        msg = f"{declaration.name} declares no table to build"
        raise UnsupportedError(msg)
    return declaration.table


def pattern_of(*, asset: str, source: Source) -> Pattern:
    if source.fetch not in FetchPattern:
        msg = f"{asset} is fetched by {source.fetch}, which no runner runs yet"
        raise UnsupportedError(msg)
    return PATTERNS[FetchPattern(source.fetch)]


def _fetch_hash(*, asset: str, declaration: Declaration, code: Code) -> str:
    pattern = pattern_of(asset=asset, source=source_of(declaration=declaration))
    # Named by the function the runner calls, so the hash follows that code
    return _hash(code=code, module=pattern.fetch.__module__)


def _table_hashes(*, asset: str, declaration: Declaration, code: Code) -> AssetHashes:
    if declaration.build is not None:
        msg = f"{asset} names a build, {declaration.build}, which no runner runs yet"
        raise UnsupportedError(msg)
    # Without a build of its own, a table is built from its own source's raw
    pattern = pattern_of(asset=asset, source=source_of(declaration=declaration))
    return AssetHashes(
        # The reader and the cleaning both decide what a key holds, and each
        # pattern's build reaches both
        code_hash=_hash(code=code, module=pattern.build.__module__),
        config_hash=config_hash(declaration=declaration),
        environment_hash=code.environment_hash,
    )


def _hash(*, code: Code, module: str) -> str:
    return reached_code(root=code.source, entries=(module,)).code_hash

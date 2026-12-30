import importlib
import inspect
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import Field

from fryer.core.code_hash import reached_code
from fryer.core.data_id import config_hash
from fryer.core.declaration import (
    RAW_PREFIX,
    AssetFormat,
    AssetName,
    Declaration,
    Source,
    Table,
)
from fryer.core.fetch_pattern import FetchPattern
from fryer.core.frozen import FrozenModel
from fryer.core.ids import Digest
from fryer.run.patterns import PATTERNS, Pattern
from fryer.run.planner import AssetHashes

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Mapping

    import polars as pl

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
    # Refuses, before anything is fetched, what the runner cannot run yet.
    # Most assets share the module that fetches or builds them, so each
    # module's code is followed once, not once for each asset that names it
    tables: dict[str, AssetHashes] = {}
    fetches: dict[str, str] = {}
    hashed: dict[str, str] = {}
    for asset in assets:
        declaration = graph.declarations[asset.removeprefix(RAW_PREFIX)]
        if asset.startswith(RAW_PREFIX):
            fetches[asset] = _fetch_hash(
                asset=asset, declaration=declaration, code=code, hashed=hashed
            )
        else:
            tables[asset] = _table_hashes(
                asset=asset, declaration=declaration, code=code, hashed=hashed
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


@dataclass(frozen=True, kw_only=True)
class DerivedBuild:
    # The function a derived asset names, which takes each input it reads as a
    # keyword argument, named by the input's asset after its namespace, as
    # price_paid for land_registry.price_paid, so a build says what it joins
    module: str
    function: Callable[..., pl.LazyFrame]
    # The argument each input is given as, by asset
    arguments: Mapping[AssetName, str]

    def frame(self, *, inputs: Mapping[AssetName, pl.LazyFrame]) -> pl.LazyFrame:
        return self.function(
            **{self.arguments[asset]: frame for asset, frame in inputs.items()}
        )


def derived_build(*, declaration: Declaration) -> DerivedBuild:
    # Found and checked before anything is fetched, so a build that is not
    # there, or that takes other inputs than the asset reads, fails no key
    name = declaration.name
    raw = sorted(read for read in declaration.reads if read.startswith(RAW_PREFIX))
    if raw:
        msg = f"{name} reads {', '.join(raw)}, and a derived build reads tables only"
        raise UnsupportedError(msg)
    arguments = {read: read.partition(".")[2] for read in declaration.reads}
    if len(set(arguments.values())) != len(arguments):
        msg = (
            f"{name} reads two assets of one name in different namespaces, so"
            " its build cannot take each by name"
        )
        raise UnsupportedError(msg)
    module, _, function_name = str(declaration.build).partition(":")
    try:
        function = getattr(importlib.import_module(module), function_name)
    except (ImportError, AttributeError) as error:
        msg = f"{name} names a build, {declaration.build}, that is not there"
        raise UnsupportedError(msg) from error
    taken = inspect.signature(function).parameters.values()
    wanted = sorted(arguments.values())
    if any(each.kind is not each.KEYWORD_ONLY for each in taken) or wanted != sorted(
        each.name for each in taken
    ):
        msg = (
            f"{name} names a build, {declaration.build}, which must take only"
            f" {', '.join(wanted)}, by keyword, as the inputs it reads"
        )
        raise UnsupportedError(msg)
    return DerivedBuild(module=module, function=function, arguments=arguments)


def pattern_of(*, asset: str, source: Source) -> Pattern:
    if source.fetch not in FetchPattern:
        msg = f"{asset} is fetched by {source.fetch}, which no runner runs yet"
        raise UnsupportedError(msg)
    return PATTERNS[FetchPattern(source.fetch)]


def _fetch_hash(
    *, asset: str, declaration: Declaration, code: Code, hashed: dict[str, str]
) -> str:
    pattern = pattern_of(asset=asset, source=source_of(declaration=declaration))
    # Named by the function the runner calls, so the hash follows that code
    return _hash(code=code, module=pattern.fetch.__module__, hashed=hashed)


def _table_hashes(
    *, asset: str, declaration: Declaration, code: Code, hashed: dict[str, str]
) -> AssetHashes:
    return AssetHashes(
        code_hash=_hash(
            code=code,
            module=_built_by(asset=asset, declaration=declaration),
            hashed=hashed,
        ),
        config_hash=config_hash(declaration=declaration),
        environment_hash=code.environment_hash,
    )


def _built_by(*, asset: str, declaration: Declaration) -> str:
    # The module whose code decides what a key holds
    if declaration.format is not AssetFormat.TABLE:
        # A declaration may give an index, but only tables are built yet
        msg = f"{asset} is an {declaration.format}, which no runner builds yet"
        raise UnsupportedError(msg)
    if declaration.source is None:
        return derived_build(declaration=declaration).module
    if declaration.build is not None:
        msg = (
            f"{asset} names a build, {declaration.build}, which no runner runs"
            " yet for a dataset that fetches"
        )
        raise UnsupportedError(msg)
    # Without a build of its own, a table is built from its own source's raw.
    # The reader and the cleaning both decide what a key holds, and each
    # pattern's build reaches both
    return pattern_of(
        asset=asset, source=source_of(declaration=declaration)
    ).build.__module__


def _hash(*, code: Code, module: str, hashed: dict[str, str]) -> str:
    # hashed holds what this call of code_hashes has already followed, by
    # module; kept no longer, so a later call reads the files as they are then
    if module not in hashed:
        hashed[module] = reached_code(root=code.source, entries=(module,)).code_hash
    return hashed[module]

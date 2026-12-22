import textwrap
from typing import TYPE_CHECKING, NoReturn

from fryer.core.declaration import RAW_PREFIX, AssetName, Declaration
from fryer.core.frozen import FrozenModel
from fryer.core.keys import key_problems
from fryer.core.load import DeclarationError, load_declaration

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path


class Graph(FrozenModel):
    # By name; one file per declaration, found in datasets/ rather than listed
    declarations: dict[AssetName, Declaration]
    # What each asset reads, raw assets included, upstream before downstream
    inputs: dict[AssetName, tuple[AssetName, ...]]


class GraphError(Exception):
    pass


class _CycleError(Exception):
    pass


def load_graph(*, directory: Path) -> Graph:
    declarations, problems = _declarations(directory=directory)
    if problems:
        _refuse(directory=directory, problems=problems)
    inputs = _inputs(declarations=declarations)
    # Missing reads and a cycle are found in one pass, so one round fixes both
    problems = _missing(inputs=inputs, declarations=declarations)
    try:
        order = _upstream_first(inputs=inputs)
    except _CycleError as error:
        problems.append(str(error))
    if problems:
        _refuse(directory=directory, problems=problems)
    problems = key_problems(declarations=declarations, order=order)
    if problems:
        _refuse(directory=directory, problems=problems)
    return Graph(
        declarations=declarations,
        inputs={asset: inputs[asset] for asset in order},
    )


def _declarations(*, directory: Path) -> tuple[dict[str, Declaration], list[str]]:
    declarations: dict[str, Declaration] = {}
    problems: list[str] = []
    for path in sorted(directory.iterdir()):
        # Anything else would be skipped silently, as a misspelt .tml would be
        if path.suffix != ".toml" or path.is_dir():
            problems.append(f"{path.name} is not a .toml declaration")
            continue
        try:
            declaration = load_declaration(path=path)
        except DeclarationError as error:
            problems.append(str(error))
            continue
        declarations[declaration.name] = declaration
    return declarations, problems


def _inputs(*, declarations: Mapping[str, Declaration]) -> dict[str, tuple[str, ...]]:
    inputs: dict[str, tuple[str, ...]] = {}
    for name, declaration in declarations.items():
        if declaration.source is None:
            inputs[name] = tuple(sorted(declaration.reads))
            continue
        # A source makes a raw asset, and a table from it if it declares one
        raw = f"{RAW_PREFIX}{name}"
        inputs[raw] = tuple(sorted(declaration.source.reads))
        if declaration.table is not None:
            inputs[name] = (raw,)
    return inputs


def _missing(
    *, inputs: Mapping[str, tuple[str, ...]], declarations: Mapping[str, Declaration]
) -> list[str]:
    return [
        f"{asset} reads {read}, {_why_missing(read=read, declarations=declarations)}"
        for asset, reads in sorted(inputs.items())
        for read in reads
        if read not in inputs
    ]


def _why_missing(*, read: str, declarations: Mapping[str, Declaration]) -> str:
    if read in declarations:
        return f"which keeps raw only: read {RAW_PREFIX}{read}"
    if read.removeprefix(RAW_PREFIX) in declarations:
        return f"but {read.removeprefix(RAW_PREFIX)} has no source, so no raw asset"
    return "which no declaration makes"


def _upstream_first(*, inputs: Mapping[str, tuple[str, ...]]) -> tuple[str, ...]:
    done: dict[str, None] = {}

    def visit(*, asset: str, path: tuple[str, ...]) -> None:
        if asset in done:
            return
        if asset in path:
            cycle = (*path[path.index(asset) :], asset)
            msg = f"the declarations read in a cycle: {' reads '.join(cycle)}"
            raise _CycleError(msg)
        # A missing read is reported on its own, not as part of a cycle
        for read in inputs[asset]:
            if read in inputs:
                visit(asset=read, path=(*path, asset))
        done[asset] = None

    for asset in sorted(inputs):
        visit(asset=asset, path=())
    return tuple(done)


def _refuse(*, directory: Path, problems: list[str]) -> NoReturn:
    listed = "\n".join(textwrap.indent(problem, "  ") for problem in problems)
    msg = f"{directory} does not hold a valid graph:\n{listed}"
    raise GraphError(msg)

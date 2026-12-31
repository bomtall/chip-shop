from typing import TYPE_CHECKING

from fryer.core.declaration import DType

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from fryer.core.declaration import Table

# The dtypes of a figure. Said here, not taken from fryer.core.vocabulary's
# NUMBER_DTYPES, as that module is kept out of every build, so a validator's
# word changes no build's code hash, and reading it here would bring it into
# every spreadsheet's
FIGURES = frozenset({DType.I64, DType.F64})


def figures_of(*, table: Table) -> list[str]:
    # A table's figures: each column it declares a number outside its key, in
    # the order it declares them
    return [
        name
        for name, column in table.columns.items()
        if column.dtype in FIGURES and name not in table.primary_key
    ]


def headers_of(
    *, table: Table, names: Iterable[str], present: Sequence[str]
) -> list[str]:
    # The header each of these columns is read from, by whichever of its
    # names the source has
    read = table.read_names()
    return [header for name in names for header in read[name] if header in present]

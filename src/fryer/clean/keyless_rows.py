from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.sheet_cells import number_text
from fryer.core.declaration import DType
from fryer.core.sheet_layout import KEYLESS_ROWS

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from fryer.core.declaration import Table

# The dtypes of a figure, which a row that carries nothing holds none of but
# 0. Said here, not taken from fryer.core.vocabulary's NUMBER_DTYPES, as that
# module is kept out of every build, so a validator's word changes no build's
# code hash, and reading it here would bring it into every spreadsheet's
FIGURES = frozenset({DType.I64, DType.F64})
# A figure of zero, as the reader writes a number
ZERO = number_text(value=0)


def keyless_rows(*, table: Table, raw: pl.LazyFrame, count: int) -> pl.LazyFrame:
    """Pass over the rows whose key has an empty cell and that carry nothing.

    A row carries nothing when each of its figures, the cells of the columns
    the table declares a number outside its key, is empty or 0, as a row a
    source writes for a flow it has no port for and counts none of. The
    table holds as many as its source says, so one more or one fewer, as a
    release that writes another such row or fills one in gives, fails the
    build, to be declared again. A row whose key has an empty cell but that
    carries a figure is kept, for the validators to hold back its null key,
    so no figure is passed over.
    """
    present = raw.collect_schema().names()
    read = table.read_names()
    if any(not set(read[name]) & set(present) for name in table.primary_key):
        # A key column the header lacks, which clean_table refuses, as it does
        # any declared column missing
        return raw
    keys = _headers(read=read, names=table.primary_key, present=present)
    figures = _headers(
        read=read,
        names=(
            name
            for name, column in table.columns.items()
            if column.dtype in FIGURES and name not in table.primary_key
        ),
        present=present,
    )
    unkeyed = pl.any_horizontal(pl.col(header).is_null() for header in keys)
    # Seeded, so a table of no figures has rows that carry nothing
    empty = pl.all_horizontal(
        pl.lit(value=True),
        *(pl.col(header).is_null() | (pl.col(header) == ZERO) for header in figures),
    )
    keyless = unkeyed & empty
    found = raw.select(keyless.sum()).collect().item()
    if found != count:
        verb = "does" if found == 1 else "do"
        msg = (
            f"params.{KEYLESS_ROWS} is {count}, the rows of the table that have an"
            " empty cell in their key and carry nothing, each figure empty or"
            f" {ZERO}, and {found} {verb}: a release that writes another such row,"
            " or fills one in"
            f"{_past_those_counted(rows=raw.filter(keyless).select(keys), count=count)}"
        )
        raise CleanError(msg)
    return raw.filter(~keyless)


def _past_those_counted(*, rows: pl.LazyFrame, count: int) -> str:
    # The first such row past those the source counts, in the sheet's order,
    # by its key's cells, so it is found among many; none where there are
    # fewer than it counts
    past = rows.slice(count, 1).collect()
    if past.is_empty():
        return ""
    fields = "; ".join(
        f"{header}: {'empty' if text is None else text}"
        for header, text in past.row(0, named=True).items()
    )
    return f"; the first past those counted has {fields}"


def _headers(
    *, read: Mapping[str, tuple[str, ...]], names: Iterable[str], present: Sequence[str]
) -> list[str]:
    # The header each of these columns is read from, by whichever of its
    # names the source has
    return [header for name in names for header in read[name] if header in present]

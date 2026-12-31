from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.sheet_cells import number_text
from fryer.core.declaration import DType
from fryer.core.frozen import FrozenModel
from fryer.core.sheet_layout import ADDED, KEYLESS_ROWS, KEYLESS_SUBTOTALS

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


class Counted(FrozenModel):
    # How many rows of a kind passed over a source's param says the table
    # holds, which rows they are, and what a release does to give another
    # number of them
    param: str
    count: int
    which: str
    release: str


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
    if _lacks_key(read=read, names=table.primary_key, present=present):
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
    return _passed_over(
        raw=raw,
        rows=unkeyed & empty,
        counted=Counted(
            param=KEYLESS_ROWS,
            count=count,
            which=(
                "have an empty cell in their key and carry nothing, each figure"
                f" empty or {ZERO}"
            ),
            release="writes another such row, or fills one in",
        ),
        named=keys,
    )


def keyless_subtotals(
    *, table: Table, raw: pl.LazyFrame, count: int, period_columns: bool
) -> pl.LazyFrame:
    """Pass over the rows whose key has an empty cell, each a subtotal.

    As a table whose districts of each kind are led by a row of their
    subtotal, which names no area, as it is none, so has no code: each of its
    figures the sum of theirs, which a reader sums again from the rows kept.
    Each such row is passed over, whatever it carries. The sheet's own rows
    are judged, before any is read as a row for each period, so where the
    periods are columns the key's period, which the reader adds then, is no
    cell of theirs. The table holds as many as its source says, so one more
    or one fewer, as a release that writes another, gives one a key or leaves
    another row's key empty gives, fails the build, to be declared again.
    """
    present = raw.collect_schema().names()
    read = table.read_names()
    own = [name for name in table.primary_key if not (period_columns and name in ADDED)]
    if _lacks_key(read=read, names=own, present=present):
        return raw
    keys = _headers(read=read, names=own, present=present)
    # Seeded, so a key of no column of the sheet's own, as a period's alone,
    # names no row
    unkeyed = pl.any_horizontal(
        pl.lit(value=False), *(pl.col(header).is_null() for header in keys)
    )
    return _passed_over(
        raw=raw,
        rows=unkeyed,
        counted=Counted(
            param=KEYLESS_SUBTOTALS,
            count=count,
            which="have an empty cell in their key, each a subtotal of others",
            release="writes another such row, gives one a key, or leaves a key empty",
        ),
        # By each of its cells the table declares, as every cell of its key
        # may be empty
        named=_headers(read=read, names=table.columns, present=present),
    )


def _lacks_key(
    *, read: Mapping[str, tuple[str, ...]], names: Iterable[str], present: Sequence[str]
) -> bool:
    # A key column the header lacks, which clean_table refuses, as it does any
    # declared column missing, so the rows are left for it
    return any(not set(read[name]) & set(present) for name in names)


def _passed_over(
    *, raw: pl.LazyFrame, rows: pl.Expr, counted: Counted, named: Sequence[str]
) -> pl.LazyFrame:
    # The rows that match passed over, where there are as many as the source
    # counts, and otherwise refused, naming the first past those counted by
    # the cells named
    found = raw.select(rows.sum()).collect().item()
    if found != counted.count:
        verb = "does" if found == 1 else "do"
        past = _past_those_counted(
            rows=raw.filter(rows).select(named), count=counted.count
        )
        msg = (
            f"params.{counted.param} is {counted.count}, the rows of the table"
            f" that {counted.which}, and {found} {verb}: a release that"
            f" {counted.release}{past}"
        )
        raise CleanError(msg)
    return raw.filter(~rows)


def _past_those_counted(*, rows: pl.LazyFrame, count: int) -> str:
    # The first such row past those the source counts, in the sheet's order,
    # by the cells named, so it is found among many; none where there are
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

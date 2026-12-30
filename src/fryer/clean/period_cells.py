from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.sheet_periods import period_of

if TYPE_CHECKING:
    from fryer.core.declaration import Table

# Each month by how %b writes it, as a time_format reads it, and in full, so a
# month written either way, in any case, is written as %b writes it
MONTHS = (
    ("Jan", "January"),
    ("Feb", "February"),
    ("Mar", "March"),
    ("Apr", "April"),
    ("May", "May"),
    ("Jun", "June"),
    ("Jul", "July"),
    ("Aug", "August"),
    ("Sep", "September"),
    ("Oct", "October"),
    ("Nov", "November"),
    ("Dec", "December"),
)
NAMED = {name.upper(): short for short, full in MONTHS for name in (short, full)}
# What parts a period's words
SPACE = " "


def period_cells(*, table: Table, raw: pl.LazyFrame, column: str) -> pl.LazyFrame:
    """Read each cell of a declared column of periods as the period it names.

    As people write periods, so one time_format reads every cell: less the
    notes in square brackets after it, as a period's header cell is read, so
    a month a release marks revised or provisional, as Aug 2026 [r], or gives
    a note, as Sep 2026 [note 5], is the month the release before gave
    unmarked, and a cell whose brackets are not notes after its period fails
    the build; and with each word that names a month, in capitals or in
    full, as JAN or June, written as %b writes it, Jan or Jun, so a table that
    writes June and July in full, or every month in capitals, reads by %b.
    Any other text is left as it is, for the column's cast to read or refuse.
    """
    # By whichever of the column's names the header has; one it has none of is
    # missing, which clean_table refuses, as it does any declared column
    # missing. Each text once, in the sheet's order, as a column of periods
    # repeats them, so the first cell refused is the first on the sheet
    present = raw.collect_schema().names()
    read = raw
    for header in (name for name in table.read_names()[column] if name in present):
        texts = raw.select(pl.col(header).drop_nulls().unique(maintain_order=True))
        periods = {
            text: _period(text=text, header=header)
            for text in texts.collect().to_series()
        }
        read = read.with_columns(pl.col(header).replace_strict(periods))
    return read


def _period(*, text: str, header: str) -> str:
    period = period_of(text=text, holder=f"column {header}")
    return SPACE.join(NAMED.get(word.upper(), word) for word in period.split(SPACE))

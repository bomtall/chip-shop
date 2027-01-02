from typing import TYPE_CHECKING

from fryer.clean.after_periods import after_periods
from fryer.clean.before_periods import before_periods
from fryer.clean.capped_figures import capped_figures
from fryer.clean.figure_cells import figure_cells
from fryer.clean.group_rows import group_rows
from fryer.clean.keyless_rows import keyless_rows, keyless_subtotals
from fryer.clean.month_periods import month_periods
from fryer.clean.period_cells import period_cells
from fryer.clean.quarter_cells import quarter_cells
from fryer.clean.rolling_periods import rolling_periods
from fryer.clean.rows_elsewhere import rows_elsewhere
from fryer.clean.sheet_periods import period_rows
from fryer.clean.sheet_table import read_table_past_blanks
from fryer.clean.table import clean_table
from fryer.core.capped_figures import capped_figures_of
from fryer.core.header_blanks import header_blanks_of
from fryer.core.quarter_cells import quarter_cells_of
from fryer.core.sheet_layout import (
    after_periods_of,
    before_periods_of,
    figure_commas_of,
    group_rows_of,
    keyless_rows_of,
    keyless_subtotals_of,
    layout_of,
    month_periods_of,
    period_cells_of,
    period_columns_of,
    period_unit_of,
    revision_marks_of,
    rolling_periods_of,
    rows_elsewhere_of,
)

if TYPE_CHECKING:
    import polars as pl

    from fryer.clean.raw_key import RawKey
    from fryer.core.declaration import Source, Table


def build_spreadsheet(*, table: Table, raw: RawKey) -> pl.LazyFrame:
    # The build of a workbook that names none: the table on the sheet its
    # source names read as text by its header, run on past the cells its source
    # says are blank, each column named by its unit too where its source says a
    # row of them is below the header, each row with the group the row at or
    # above it leads where its source says which rows lead one, less the rows
    # another declaration reads where its source names them by their label,
    # less the subtotals that name no key where its source counts them, each
    # cell of a column of periods as the period it names where its source says,
    # the day of a date on another day than its period's first kept beside it,
    # each cell of a column of periods of three months running as the sheet
    # writes it, less a note's number, and of one of quarters as its last month
    # and its year in full, less its note's number and its mark, the mark kept
    # where the table declares its column, where its source says, as a row for
    # each id and period where its source says its periods are columns, less
    # the columns after them and before them where its source says how they
    # start and how they read, each period's header in the unit its source
    # says, if it says, each mark of a period's cell or header, revised or
    # provisional, kept where the table declares its column, whether a period's
    # header says it covers part of its year only, and its last quarter, kept
    # where the table declares their columns, each period of a second kind read
    # as its year beside its month where its source says how one is headed,
    # each figure past its cap, as 104+, read as its number where its source
    # says which columns may have one, the cap kept beside it, each figure
    # written as text read less the commas between its thousands and the
    # revision's mark after it where its source says it may have them, the
    # mark kept, less the rows that name no key and carry nothing where its
    # source counts them, then cleaned as its columns declare. One module, as
    # for a file of rows, so the code hash follows the reader as well as the
    # cleaning
    layout = layout_of(source=raw.source)
    read = read_table_past_blanks(
        path=raw.path,
        layout=layout,
        blanks=header_blanks_of(source=raw.source, header=layout.header),
    )
    groups = group_rows_of(source=raw.source)
    if groups is not None:
        read = group_rows(table=table, raw=read, groups=groups)
    elsewhere = rows_elsewhere_of(source=raw.source)
    if elsewhere is not None:
        read = rows_elsewhere(table=table, raw=read, elsewhere=elsewhere)
    period_columns = period_columns_of(source=raw.source)
    subtotals = keyless_subtotals_of(source=raw.source)
    if subtotals is not None:
        read = keyless_subtotals(
            table=table, raw=read, count=subtotals, period_columns=period_columns
        )
    read = _periods_read(table=table, raw=read, source=raw.source)
    if period_columns:
        read = _period_rows(table=table, raw=read, source=raw.source)
    capped = capped_figures_of(source=raw.source)
    if capped is not None:
        read = capped_figures(table=table, raw=read, columns=capped)
    commas = figure_commas_of(source=raw.source)
    marks = revision_marks_of(source=raw.source)
    if commas or marks:
        read = figure_cells(table=table, raw=read, commas=commas, marks=marks)
    keyless = keyless_rows_of(source=raw.source)
    if keyless is not None:
        read = keyless_rows(table=table, raw=read, count=keyless)
    return clean_table(table=table, raw=read, key=raw.key)


def _periods_read(*, table: Table, raw: pl.LazyFrame, source: Source) -> pl.LazyFrame:
    # Each cell of a column of periods as the period it names, of one of
    # periods of three months running as the sheet writes it, and of one of
    # quarters as the quarter it names, where the source says, before any
    # period column is read as rows
    read = raw
    periods = period_cells_of(source=source)
    if periods is not None:
        read = period_cells(table=table, raw=read, column=periods)
    rolling = rolling_periods_of(source=source)
    if rolling is not None:
        read = rolling_periods(table=table, raw=read, column=rolling)
    quarters = quarter_cells_of(source=source)
    if quarters is not None:
        read = quarter_cells(table=table, raw=read, quarters=quarters)
    return read


def _period_rows(*, table: Table, raw: pl.LazyFrame, source: Source) -> pl.LazyFrame:
    # A table of period columns as a row for each id and period: less the
    # columns after and before its periods, where its source says how they
    # start and read, before any period is read, then each period of a second
    # kind read as its year beside its month, where its source says how one is
    # headed
    read = raw
    starts = after_periods_of(source=source)
    if starts is not None:
        read = after_periods(table=table, raw=read, starts=starts)
    parts = before_periods_of(source=source)
    if parts is not None:
        read = before_periods(table=table, raw=read, parts=parts)
    read = period_rows(table=table, raw=read, unit=period_unit_of(source=source))
    months = month_periods_of(source=source)
    if months is not None:
        read = month_periods(raw=read, periods=months)
    return read

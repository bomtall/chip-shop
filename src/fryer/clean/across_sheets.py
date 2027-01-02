from itertools import count, zip_longest
from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.sheet_table import read_table_past_blanks, workbook_of
from fryer.core.header_blanks import header_blanks_of
from fryer.core.sheet_layout import column_letters, layout_of, parted
from fryer.core.sheet_set import (
    SHEETS,
    SHEETS_KEYED_BY,
    SHEETS_PASSED_OVER,
    layouts_of,
    sheet_set_of,
)

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from fryer.core.declaration import Source
    from fryer.core.header_blanks import HeaderBlanks
    from fryer.core.sheet_layout import SheetLayout
    from fryer.core.sheet_set import SheetSet


def read_sheets(*, path: Path, source: Source) -> pl.LazyFrame:
    """Read a workbook's table from the sheet its source names, or across several.

    Where the source names one sheet, the table on it is read as
    read_table_past_blanks reads it, run on past the cells the source says
    are blank. Where it names several, each laid out alike, as Defra gives
    its family food figures a sheet a region, each laid out as the UK's
    sheet is, the workbook holds those sheets and the others the source
    names, and no other, so a sheet a release adds, drops or renames fails
    the build rather than being read, or left unread, unseen. Each sheet's
    table is read so, in the one layout the source gives, and is headed as
    the first sheet's, each column named alike and in the same order, so a
    sheet laid out otherwise fails, as one of another year or column does.
    Its rows follow those of the sheet before it, in the order the source
    names the sheets, each with its sheet's name, as the workbook writes it,
    in a column of the name the source gives, which no sheet's header may
    name, as it would be read into it, then replaced.
    """
    sheets = sheet_set_of(source=source)
    if sheets is None:
        layout = layout_of(source=source)
        blanks = header_blanks_of(source=source, header=layout.header)
        return read_table_past_blanks(path=path, layout=layout, blanks=blanks)
    _refuse_other_sheets(path=path, sheets=sheets)
    layouts = layouts_of(source=source)
    first, *others = layouts
    # Each sheet's header starts at the one cell, so it runs on past the same
    # blank cells on each
    blanks = header_blanks_of(source=source, header=first.header)
    reads = [
        read_table_past_blanks(path=path, layout=layout, blanks=blanks)
        for layout in layouts
    ]
    heading = reads[0].collect_schema().names()
    for layout, read in zip(others, reads[1:], strict=True):
        _refuse_headed_otherwise(
            first=first,
            heading=heading,
            layout=layout,
            blanks=blanks,
            names=read.collect_schema().names(),
        )
    if sheets.keyed_by in heading:
        msg = (
            f"sheet {first.sheet}'s header has a column {sheets.keyed_by}, the"
            f" name of the column params.{SHEETS_KEYED_BY} adds"
        )
        raise CleanError(msg)
    return pl.concat(
        [
            read.with_columns(pl.lit(layout.sheet).alias(sheets.keyed_by))
            for layout, read in zip(layouts, reads, strict=True)
        ],
        how="vertical",
    )


def _refuse_other_sheets(*, path: Path, sheets: SheetSet) -> None:
    # Each sheet of the workbook is one the source names, read or passed
    # over, and each it names is there
    present = workbook_of(data=path.read_bytes()).reader.sheet_names
    named = (*sheets.read, *sheets.passed_over)
    unnamed = [sheet for sheet in present if sheet not in named]
    if unnamed:
        msg = (
            f"the workbook has sheets {parted(texts=unnamed)}, which neither"
            f" params.{SHEETS} nor params.{SHEETS_PASSED_OVER} names: a sheet a"
            " release added or renamed"
        )
        raise CleanError(msg)
    missing = [sheet for sheet in named if sheet not in present]
    if missing:
        msg = (
            f"the workbook has no sheet {parted(texts=missing)}, which"
            f" params.{SHEETS} or params.{SHEETS_PASSED_OVER} names: a sheet a"
            " release dropped or renamed"
        )
        raise CleanError(msg)


def _refuse_headed_otherwise(
    *,
    first: SheetLayout,
    heading: Sequence[str],
    layout: SheetLayout,
    blanks: HeaderBlanks,
    names: Sequence[str],
) -> None:
    # A sheet's header names its columns as the first sheet's does, column by
    # column, the first named otherwise named by a refusal, blank where a
    # header ends before it. A column blank throughout is read by no name, so
    # the columns named are counted past it
    named = (
        column
        for column in count(layout.header.column)
        if column not in blanks.blank_columns
    )
    for (one, other), number in zip(zip_longest(heading, names), named, strict=False):
        if one != other:
            column = column_letters(column=number)
            msg = (
                f"sheet {layout.sheet} is headed otherwise than sheet"
                f" {first.sheet}, the first params.{SHEETS} names: its header's"
                f" column {column} is {other or 'blank'}, where {first.sheet}'s is"
                f" {one or 'blank'}, and each sheet a table is read across is laid"
                " out alike"
            )
            raise CleanError(msg)

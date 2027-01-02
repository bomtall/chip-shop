from datetime import date
from operator import attrgetter
from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.figure_cells import figure_cells
from fryer.clean.sheet_table import read_sheet
from fryer.core.frozen import FrozenModel
from fryer.core.months import MONTH_NAMES
from fryer.core.period import MONTHS
from fryer.core.sections import (
    AFTER_SECTIONS,
    BESIDE_SECTIONS,
    IDS_BESIDE_PERIODS,
    MARK,
    MARKS,
    MONTHS_WITHOUT_YEAR,
    PERCENT_SIGN,
    PERCENTAGES,
    SECTION,
    SECTION_COLUMNS,
    UNTOTALLED_SECTIONS,
    sheet_of,
)
from fryer.core.sheet_layout import PERIOD, one_line, parted

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from fryer.core.declaration import Table
    from fryer.core.publications import Publication
    from fryer.core.sections import Block, Sections

# A row of the file, each field as written, or None where it is blank
type Row = tuple[str | None, ...]


class _Start(FrozenModel):
    # A section's label and the place of the row it leads with
    label: str
    at: int


class _Group(FrozenModel):
    # A period as a section's heading names it, and the place of the first of
    # the columns under it
    period: str
    at: int


class _Columns(FrozenModel):
    # How a section's columns are laid out: its id columns' names, then those
    # of each group, alike in every group, each as the table declares it,
    # each group under its period, and where its last column ends
    ids: tuple[str, ...]
    figures: tuple[str, ...]
    groups: tuple[_Group, ...]
    end: int


class _Extent(FrozenModel):
    # Where a section's rows are: from the place of the first to the place
    # before end, its total's or the blank row that ends them, and the place
    # of the first row after the section
    first: int
    end: int
    after: int


def scan_sections(
    *, path: Path, sections: Sections, table: Table, publication: Publication
) -> pl.LazyFrame:
    """Read a file that holds its table in sections, a row for each row and period.

    Each section is led by a row whose first field is its label, as the
    source's params give it, and which names a period in the first field of
    each group of columns after the id columns; then a row naming the
    columns, the id columns' and each group's alike; then its rows, to a row
    of its total, whose label is in any of its id columns. A row of the
    result is one of a section's rows in one period: the section's label, its
    id columns, the period and the group's figures, each column by the name
    the table declares it under, so sections that name a column otherwise
    are read alike. Passed over, as each is the sum of what is kept: a group
    whose period starts as a total's does, each section's total, and every
    row before the first section, as its title and England's figures. A total
    among those, which would be of a section no label leads, any other row
    outside a section that is not blank, a field past a section's last
    column, a section with no total, and groups named otherwise fail the
    build, so nothing is passed over unseen. Every field is read as text, for
    clean_table to cast, but for a figure's spaces at either end, its commas
    between its thousands, and its percent sign where the table says it is
    written as a percentage; and where the source gives marks, a group that
    gives one in place of its figures is read with them null and the mark
    beside them.

    Where the source names a sheet, the file is a workbook, each row of the
    sheet's cells a row of fields, as sheet_cells reads them, the sheet named
    for the quarter the key's period starts in where its name says so, and a
    mark merged over a group's cells, which reads in its first alone, is read
    as given in each. Where it says so, each section's periods are on a row of
    their own below the row of its label, which holds nothing else, and its
    id columns may be named beside them, the row below naming the groups'
    columns alone; each period may name its month alone, read as that month
    of the key's period, with its year, a month of no other failing; a
    section it says gives no total ends at a blank row, a total among its
    rows failing; the row after the last section is England's, by its label,
    passed over with the notes below it, each a row of one field; and a
    block of cells beside the sections is passed over, each of its rows given
    again by a section's row among its id fields, and failing where it is
    not, or where the block holds nothing.
    """
    read = _rows(
        path=path, sheet=sheet_of(sections=sections, first_day=publication.first_day)
    )
    block = sections.beside
    beside = [] if block is None else _beside(rows=read, block=block)
    rows = read if block is None else _without_beside(rows=read, block=block)
    starts = _starts(rows=rows, sections=sections)
    laid_out = [
        _columns(rows=rows, start=start, sections=sections, table=table)
        for start in starts
    ]
    _refuse_unled(
        rows=rows, first=starts[0], ids=len(laid_out[0].ids), sections=sections
    )
    months = _months(publication=publication)
    frames = []
    given: list[Row] = []
    for number, (start, columns) in enumerate(zip(starts, laid_out, strict=True)):
        last = number + 1 == len(starts)
        following = len(rows) if last else starts[number + 1].at
        extent = _extent(
            rows=rows,
            start=start,
            following=following,
            ids=len(columns.ids),
            sections=sections,
        )
        _refuse_after(
            rows=rows,
            first=extent.after,
            following=following,
            last=last,
            sections=sections,
        )
        _refuse_past_end(
            rows=rows[extent.first : extent.after],
            first=extent.first,
            start=start,
            columns=columns,
        )
        section_rows = rows[extent.first : extent.end]
        given.extend(row[: len(columns.ids)] for row in section_rows)
        frames.append(
            _read(
                rows=section_rows,
                first=extent.first,
                start=start,
                columns=_read_groups(
                    columns=columns, sections=sections, months=months, start=start
                ),
                sections=sections,
            )
        )
    _refuse_unlike(frames=frames, starts=starts)
    if block is not None:
        _refuse_beside_unread(beside=beside, given=given, block=block)
    every = pl.concat(frames)
    percentages = _percentages(frame=every, sections=sections, table=table)
    # Its figures carry no revision's mark, [r], which marks=False says, as
    # 16.2k reads one in a spreadsheet's cell; params.marks, which stand in
    # place of a month's figures, are read above, in _figures
    return figure_cells(table=table, raw=percentages.lazy(), commas=True, marks=False)


def _rows(*, path: Path, sheet: str | None) -> list[Row]:
    # A file of text's rows of fields, each as written but a field of spaces
    # alone, which holds nothing; or a workbook's sheet's rows of cells, from
    # its first column, as sheet_cells reads them, less the whitespace at
    # their ends
    if sheet is None:
        read = pl.scan_csv(path, has_header=False, infer_schema=False, glob=False)
        return [
            tuple(_field(text=each) for each in row) for row in read.collect().rows()
        ]
    cells = read_sheet(path=path, sheet=sheet)
    columns = [
        cells.column(number=number)
        for number in range(1, cells.first_column + len(cells.columns))
    ]
    return [tuple(column[at] for column in columns) for at in range(cells.height)]


def _months(*, publication: Publication) -> list[date]:
    # The first day of each month of the key's period, in order
    months = []
    day = publication.first_day.replace(day=1)
    while day <= publication.last_day:
        months.append(day)
        day = date(day.year + day.month // MONTHS, day.month % MONTHS + 1, 1)
    return months


def _field(*, text: str | None) -> str | None:
    # A field of spaces alone holds nothing, as an empty one does
    return text if text is not None and text.strip() else None


def _beside(*, rows: Sequence[Row], block: Block) -> list[Row]:
    # The rows of the block beside the sections that hold anything; a block
    # that holds nothing fails, as what it named may have moved
    columns = range(block.first.column - 1, block.last.column)
    cells = [
        tuple(row[each] if each < len(row) else None for each in columns)
        for row in rows[block.first.row - 1 : block.last.row]
    ]
    held = [each for each in cells if any(each)]
    if not held:
        msg = (
            f"the file holds nothing in {block.reference()}, the cells"
            f" params.{BESIDE_SECTIONS} says are beside its sections, which may"
            " have moved"
        )
        raise CleanError(msg)
    return held


def _without_beside(*, rows: Sequence[Row], block: Block) -> list[Row]:
    # The rows with the block's cells blank, so no section reads them
    columns = range(block.first.column - 1, block.last.column)
    inside = range(block.first.row - 1, block.last.row)
    return [
        tuple(
            None if at in inside and each in columns else field
            for each, field in enumerate(row)
        )
        for at, row in enumerate(rows)
    ]


def _refuse_beside_unread(
    *, beside: Sequence[Row], given: Sequence[Row], block: Block
) -> None:
    # Each row of the block is given again by a section's row, among its id
    # fields, in order and run together, so nothing it holds is lost
    for cells in beside:
        width = len(cells)
        if not any(
            tuple(ids[at : at + width]) == cells
            for ids in given
            for at in range(len(ids) - width + 1)
        ):
            written = ", ".join(each or "a blank cell" for each in cells)
            msg = (
                f"{written}, in {block.reference()}, the cells"
                f" params.{BESIDE_SECTIONS} says are beside the sections, is given"
                " by no section's row among its id fields, so would be lost"
            )
            raise CleanError(msg)


def _name(*, text: str | None) -> str | None:
    # A label, a period or a column's name as one line, as the params that
    # name them are read
    return None if text is None else one_line(text=text)


def _starts(*, rows: Sequence[Row], sections: Sections) -> list[_Start]:
    # The row each section leads with, in the file's order; each label leads
    # one section, so a file that drops one or gives it twice fails
    found = [
        _Start(label=label, at=at)
        for at, row in enumerate(rows)
        if (label := _name(text=row[0])) in sections.labels
    ]
    labels = [start.label for start in found]
    missing = [label for label in sections.labels if label not in labels]
    if missing:
        msg = f"the file has no section led by {', '.join(missing)}"
        raise CleanError(msg)
    repeated = sorted({label for label in labels if labels.count(label) > 1})
    if repeated:
        msg = f"the file has more than one section led by {', '.join(repeated)}"
        raise CleanError(msg)
    return sorted(found, key=attrgetter("at"))


def _total_of(*, row: Row, ids: int, sections: Sections) -> str | None:
    # The label of a section's total where the row is one, in any of its id
    # fields, as files write it in the first or in the name's
    for each in row[:ids]:
        name = _name(text=each)
        if name in sections.totals:
            return name
    return None


def _refuse_unled(
    *, rows: Sequence[Row], first: _Start, ids: int, sections: Sections
) -> None:
    # The rows before the first section, a title and England's figures, are
    # passed over, so a row of a total among them is of a section no label
    # leads, as one put before the others, which would be passed over unseen
    for at in range(first.at):
        total = _total_of(row=rows[at], ids=ids, sections=sections)
        if total is not None:
            msg = (
                f"row {at + 1} of the file is a total, {total}, before the first"
                f" section, {first.label}, so of a section no declared label leads"
            )
            raise CleanError(msg)


def _extent(
    *, rows: Sequence[Row], start: _Start, following: int, ids: int, sections: Sections
) -> _Extent:
    # Where a section's rows are, below the rows it leads with: to its total,
    # or, for a section that gives none, to a blank row
    if start.label in sections.untotalled:
        return _untotalled(
            rows=rows, start=start, following=following, ids=ids, sections=sections
        )
    total = _total(
        rows=rows, start=start, following=following, ids=ids, sections=sections
    )
    return _Extent(
        first=_first_row(start=start, sections=sections), end=total, after=total + 1
    )


def _first_row(*, start: _Start, sections: Sections) -> int:
    # Below its label and its periods, on one row or two, and its columns' names
    return start.at + (3 if sections.periods_below else 2)


def _total(
    *, rows: Sequence[Row], start: _Start, following: int, ids: int, sections: Sections
) -> int:
    # The place of the row of a section's total, which ends its rows; a blank
    # row before it, or the next section or the file's end, means a row of the
    # section may be missing, or another table run into it
    totals = parted(texts=sections.totals)
    for at in range(_first_row(start=start, sections=sections), following):
        row = rows[at]
        if _total_of(row=row, ids=ids, sections=sections) is not None:
            return at
        if not any(row):
            msg = (
                f"row {at + 1} of the file is blank, among the rows of section"
                f" {start.label} before its total, {totals}"
            )
            raise CleanError(msg)
    msg = (
        f"section {start.label} has no row of its total, {totals}, before"
        f" row {following + 1} of the file"
    )
    raise CleanError(msg)


def _untotalled(
    *, rows: Sequence[Row], start: _Start, following: int, ids: int, sections: Sections
) -> _Extent:
    # A section that gives no total ends at the first blank row, or the next
    # section or the file's end; a total among its rows would be read as one
    # of them, so fails
    first = _first_row(start=start, sections=sections)
    for at in range(first, following):
        row = rows[at]
        total = _total_of(row=row, ids=ids, sections=sections)
        if total is not None:
            msg = (
                f"row {at + 1} of the file is a total, {total}, among the rows of"
                f" section {start.label}, which params.{UNTOTALLED_SECTIONS} says"
                " gives none"
            )
            raise CleanError(msg)
        if not any(row):
            return _Extent(first=first, end=at, after=at)
    return _Extent(first=first, end=following, after=following)


def _refuse_after(
    *, rows: Sequence[Row], first: int, following: int, last: bool, sections: Sections
) -> None:
    # Past a section's rows, blank rows to the next section or the file's end,
    # or, past the last where the source says, England's row and the notes
    if last and sections.after:
        _refuse_unclosed(rows=rows, first=first, sections=sections)
    else:
        _refuse_unread(rows=rows, first=first, following=following)


def _refuse_unread(*, rows: Sequence[Row], first: int, following: int) -> None:
    # Between a section's total and the next section, or the file's end, the
    # rows are blank, so no table is put there unread
    for at in range(first, following):
        if any(rows[at]):
            msg = (
                f"row {at + 1} of the file is in no section, after a section's total,"
                " and is not blank"
            )
            raise CleanError(msg)


def _refuse_unclosed(*, rows: Sequence[Row], first: int, sections: Sections) -> None:
    # After the last section, past blank rows, is England's row, by its label
    # in its first field, then the notes, each a row of one field, the first,
    # and blank rows, so no table is put there unread
    rest = [at for at in range(first, len(rows)) if any(rows[at])]
    labels = parted(texts=sections.after)
    if not rest or _name(text=rows[rest[0]][0]) not in sections.after:
        place = f"row {rest[0] + 1}" if rest else "the file's end"
        msg = (
            f"the row after the last section is not led by {labels}, as"
            f" params.{AFTER_SECTIONS} says, but {place} is next"
        )
        raise CleanError(msg)
    for at in rest[1:]:
        if rows[at][0] is None or any(rows[at][1:]):
            msg = (
                f"row {at + 1} of the file is after the row of {labels}, below the"
                " last section, and is no note, one field alone, the first"
            )
            raise CleanError(msg)


def _columns(
    *, rows: Sequence[Row], start: _Start, sections: Sections, table: Table
) -> _Columns:
    # The periods over each group, on the row of the section's label or the
    # one below it, then the row naming the columns, which a file that ends
    # before it lacks
    if _first_row(start=start, sections=sections) > len(rows):
        msg = (
            f"section {start.label} has no row naming its columns before the"
            f" file's end, at row {len(rows)}"
        )
        raise CleanError(msg)
    if not sections.periods_below:
        return _laid_out(
            heading=rows[start.at], header=rows[start.at + 1], start=start, table=table
        )
    labelled, heading = rows[start.at], rows[start.at + 1]
    header = rows[start.at + 2]
    if any(labelled[1:]) or (
        heading[0] is not None and not sections.ids_beside_periods
    ):
        msg = (
            f"section {start.label} gives more than its label on the row it leads"
            f" with, row {start.at + 1} of the file, or a field before its periods"
            " on the row below, where its periods are on a row of their own"
        )
        raise CleanError(msg)
    if sections.ids_beside_periods:
        # Each id column's name moved to the row below, where its field is
        # blank, so the section is laid out as one that names every column there
        ids = _ids_beside(heading=heading, header=header, start=start)
        header = (*heading[:ids], *header[ids:])
        heading = (*(None for _ in range(ids)), *heading[ids:])
    return _laid_out(heading=heading, header=header, start=start, table=table)


def _ids_beside(*, heading: Row, header: Row, start: _Start) -> int:
    # How many id columns the row of the periods names before them: the fields
    # before the first the row below names, each named above and blank below,
    # as each id column's name is merged over both rows
    named = [at for at, field in enumerate(header) if field is not None]
    ids = named[0] if named else 0
    if not ids or None in heading[:ids]:
        msg = (
            f"section {start.label} does not name its id columns on the row of its"
            f" periods, row {start.at + 2} of the file, before them, each above a"
            f" blank field, as params.{IDS_BESIDE_PERIODS} says"
        )
        raise CleanError(msg)
    return ids


def _laid_out(*, heading: Row, header: Row, start: _Start, table: Table) -> _Columns:
    # The periods start the groups, so the columns before the first are the
    # id columns, and each group is as wide as the others, to the last column
    # the header names
    groups = tuple(
        _Group(period=period, at=at)
        for at in range(1, len(heading))
        if (period := _name(text=heading[at])) is not None
    )
    names = [_name(text=each) for each in header]
    named = [at for at, name in enumerate(names) if name is not None]
    if not (groups and named):
        msg = (
            f"section {start.label} names no period over its columns, or no column,"
            " in the two rows it leads with"
        )
        raise CleanError(msg)
    ids, end = groups[0].at, named[-1] + 1
    width, left = divmod(end - ids, len(groups))
    if left or any(group.at != ids + n * width for n, group in enumerate(groups)):
        msg = (
            f"the periods of section {start.label},"
            f" {', '.join(group.period for group in groups)}, do not each head as"
            f" many of its {end - ids} columns after its first {ids}"
        )
        raise CleanError(msg)
    texts = [name for name in names[:end] if name is not None]
    if len(texts) < end:
        unnamed = [str(at + 1) for at in range(end) if names[at] is None]
        msg = (
            f"section {start.label} names no column {', '.join(unnamed)} of its header"
        )
        raise CleanError(msg)
    first = texts[ids : ids + width]
    for group in groups[1:]:
        under = texts[group.at : group.at + width]
        if under != first:
            msg = (
                f"section {start.label} names the columns under {group.period}"
                f" otherwise than those under {groups[0].period}: {', '.join(under)}"
            )
            raise CleanError(msg)
    declared = _declared(names=[*texts[:ids], *first], start=start, table=table)
    return _Columns(ids=declared[:ids], figures=declared[ids:], groups=groups, end=end)


def _declared(*, names: Sequence[str], start: _Start, table: Table) -> tuple[str, ...]:
    # Each column by the name the table declares it under, whichever of its
    # names the section gives it, so sections are read alike; one not declared
    # keeps its own, for clean_table to refuse
    declared = {
        each: table.source_names()[column]
        for column, read in table.read_names().items()
        for each in read
    }
    named = tuple(declared.get(name, name) for name in names)
    clashing = sorted(
        {name for name in named if name in SECTION_COLUMNS or named.count(name) > 1}
    )
    if clashing:
        msg = (
            f"section {start.label} names more than one column {', '.join(clashing)},"
            f" or one a name the reader adds, {', '.join(SECTION_COLUMNS)}"
        )
        raise CleanError(msg)
    return named


def _refuse_past_end(
    *, rows: Sequence[Row], first: int, start: _Start, columns: _Columns
) -> None:
    # A field past a section's last column, in its rows or its total, is a
    # figure no group holds, or a cell beside the sections outside the block
    # the source names
    for at, row in enumerate(rows, first):
        if any(row[columns.end :]):
            msg = (
                f"row {at + 1} of the file has a field past column {columns.end},"
                f" the last of section {start.label}"
            )
            raise CleanError(msg)


def _read_groups(
    *, columns: _Columns, sections: Sections, months: Sequence[date], start: _Start
) -> _Columns:
    # The section's columns with the groups it reads alone, but for those
    # whose periods total the others, each period with its year where the
    # source says its months are named without it
    return _Columns(
        ids=columns.ids,
        figures=columns.figures,
        groups=tuple(
            _Group(
                period=_dated(period=group.period, months=months, start=start),
                at=group.at,
            )
            if sections.months_without_year
            else group
            for group in columns.groups
            if not group.period.startswith(sections.period_totals)
        ),
        end=columns.end,
    )


def _read(
    *,
    rows: Sequence[Row],
    first: int,
    start: _Start,
    columns: _Columns,
    sections: Sections,
) -> pl.DataFrame:
    # A row for each of the section's rows and each group it reads
    ids = len(columns.ids)
    width = len(columns.figures)
    records = [
        (
            start.label,
            *row[:ids],
            group.period,
            *_figures(
                fields=row[group.at : group.at + width],
                at=at,
                period=group.period,
                sections=sections,
            ),
        )
        for at, row in enumerate(rows, first)
        for group in columns.groups
    ]
    marked = [MARK] if sections.marks else []
    names = [SECTION, *columns.ids, PERIOD, *columns.figures, *marked]
    return pl.DataFrame(records, schema=dict.fromkeys(names, pl.String), orient="row")


def _dated(*, period: str, months: Sequence[date], start: _Start) -> str:
    # A month named alone, as July, with the year it is of in the key's
    # period, as July 2010, as a period naming its year is written; one named
    # otherwise, or of no month of the period, would be dated wrongly, so fails
    for month in months:
        if MONTH_NAMES[month.month - 1] == period:
            return f"{period} {month.year}"
    named = ", ".join(MONTH_NAMES[month.month - 1] for month in months)
    msg = (
        f"section {start.label} heads a group of its columns {period}, not a month"
        f" of its key's period named alone, {named}, as"
        f" params.{MONTHS_WITHOUT_YEAR} says each is"
    )
    raise CleanError(msg)


def _figures(
    *, fields: Sequence[str | None], at: int, period: str, sections: Sections
) -> tuple[str | None, ...]:
    # A group's figures, each less the spaces at either end, which pad it and
    # are no part of its number; and where the source gives marks, the mark
    # after them, null where the group gives figures. A group that gives a
    # mark gives it in each field, in place of all its figures, as a
    # provider's month is marked whole, and one that gives none gives every
    # figure, as the marks say why a figure is missing; so a mark beside a
    # figure, another mark or a blank field fails, and so does a blank field
    # in a month no mark says is missing, rather than either be read as a
    # figure left out unsaid
    figures = tuple(None if each is None else one_line(text=each) for each in fields)
    if not sections.marks:
        return figures
    marks = {each for each in figures if each in sections.marks}
    if not marks and None not in figures:
        return (*figures, None)
    # Given in each field, or, in a workbook, merged over the group's cells,
    # which read as its first alone
    merged = sections.sheet is not None and set(figures[1:]) == {None}
    if marks and (len(set(figures)) == 1 or merged):
        return (*(None for _ in figures), *marks)
    written = ", ".join(each or "a blank field" for each in figures)
    alone = ", or in the first alone, merged," if sections.sheet is not None else ""
    msg = (
        f"row {at + 1} of the file gives {written} under {period}, neither its"
        f" figures nor one of params.{MARKS}, {parted(texts=sections.marks)}, in"
        f" each field{alone} in place of them"
    )
    raise CleanError(msg)


def _refuse_unlike(*, frames: Sequence[pl.DataFrame], starts: Sequence[_Start]) -> None:
    # Every section gives the table's columns alike, by whichever of their
    # names, so a column one section drops or renames is not left null in its
    # rows unseen
    first = frames[0].columns
    for frame, start in zip(frames, starts, strict=True):
        if frame.columns != first:
            msg = (
                f"section {start.label} gives the columns {', '.join(frame.columns)},"
                f" not those section {starts[0].label} gives, {', '.join(first)}"
            )
            raise CleanError(msg)


def _percentages(
    *, frame: pl.DataFrame, sections: Sections, table: Table
) -> pl.DataFrame:
    # Each figure of a column written as percentages is read as the number
    # before its sign; one without the sign, but for a text the column reads
    # as null, fails, as it may be a share of one rather than of a hundred
    source = table.source_names()
    replaced = []
    for name in sections.percentages:
        header = source[name]
        if header not in frame.columns:
            continue
        text = pl.col(header)
        written = text.is_null() | text.is_in(table.columns[name].nulls)
        unsigned = frame.filter(~(written | text.str.ends_with(PERCENT_SIGN)))
        if unsigned.height:
            figure, period = unsigned.select(header, PERIOD).row(0)
            msg = (
                f"column {header} has {figure} in period {period}, not written as a"
                f" percentage, with {PERCENT_SIGN} after its number, as"
                f" params.{PERCENTAGES} says"
            )
            raise CleanError(msg)
        replaced.append(
            pl.when(written)
            .then(text)
            .otherwise(text.str.strip_suffix(PERCENT_SIGN))
            .alias(header)
        )
    return frame.with_columns(replaced)

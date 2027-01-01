from operator import attrgetter
from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.figure_cells import figure_cells
from fryer.core.frozen import FrozenModel
from fryer.core.sections import (
    MARK,
    MARKS,
    PERCENT_SIGN,
    PERCENTAGES,
    SECTION,
    SECTION_COLUMNS,
)
from fryer.core.sheet_layout import PERIOD, one_line, parted

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from fryer.core.declaration import Table
    from fryer.core.sections import Sections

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


def scan_sections(*, path: Path, sections: Sections, table: Table) -> pl.LazyFrame:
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
    """
    read = pl.scan_csv(path, has_header=False, infer_schema=False, glob=False)
    rows = [tuple(_field(text=each) for each in row) for row in read.collect().rows()]
    starts = _starts(rows=rows, sections=sections)
    laid_out = [
        _columns(
            heading=rows[start.at], header=rows[start.at + 1], start=start, table=table
        )
        for start in starts
    ]
    _refuse_unled(
        rows=rows, first=starts[0], ids=len(laid_out[0].ids), sections=sections
    )
    frames = []
    for number, (start, columns) in enumerate(zip(starts, laid_out, strict=True)):
        following = starts[number + 1].at if number + 1 < len(starts) else len(rows)
        total = _total(
            rows=rows,
            start=start,
            following=following,
            ids=len(columns.ids),
            sections=sections,
        )
        _refuse_unread(rows=rows, first=total + 1, following=following)
        frames.append(
            _read(
                rows=rows[start.at + 2 : total],
                first=start.at + 2,
                start=start,
                columns=columns,
                sections=sections,
            )
        )
    _refuse_unlike(frames=frames, starts=starts)
    every = pl.concat(frames)
    percentages = _percentages(frame=every, sections=sections, table=table)
    # Its figures carry no revision's mark, [r], which marks=False says, as
    # 16.2k reads one in a spreadsheet's cell; params.marks, which stand in
    # place of a month's figures, are read above, in _figures
    return figure_cells(table=table, raw=percentages.lazy(), commas=True, marks=False)


def _field(*, text: str | None) -> str | None:
    # A field of spaces alone holds nothing, as an empty one does
    return text if text is not None and text.strip() else None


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


def _total(
    *, rows: Sequence[Row], start: _Start, following: int, ids: int, sections: Sections
) -> int:
    # The place of the row of a section's total, which ends its rows; a blank
    # row before it, or the next section or the file's end, means a row of the
    # section may be missing, or another table run into it
    totals = parted(texts=sections.totals)
    for at in range(start.at + 2, following):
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


def _columns(*, heading: Row, header: Row, start: _Start, table: Table) -> _Columns:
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


def _read(
    *,
    rows: Sequence[Row],
    first: int,
    start: _Start,
    columns: _Columns,
    sections: Sections,
) -> pl.DataFrame:
    # A row for each of the section's rows and period it reads; a field past
    # its last column is a figure no group holds
    for at, row in enumerate(rows, first):
        if any(row[columns.end :]):
            msg = (
                f"row {at + 1} of the file has a field past column {columns.end},"
                f" the last of section {start.label}"
            )
            raise CleanError(msg)
    ids = len(columns.ids)
    width = len(columns.figures)
    read = [
        group
        for group in columns.groups
        if not group.period.startswith(sections.period_totals)
    ]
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
        for group in read
    ]
    marked = [MARK] if sections.marks else []
    names = [SECTION, *columns.ids, PERIOD, *columns.figures, *marked]
    return pl.DataFrame(records, schema=dict.fromkeys(names, pl.String), orient="row")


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
    if marks and len(set(figures)) == 1:
        return (*(None for _ in figures), *marks)
    written = ", ".join(each or "a blank field" for each in figures)
    msg = (
        f"row {at + 1} of the file gives {written} under {period}, neither its"
        f" figures nor one of params.{MARKS}, {parted(texts=sections.marks)}, in"
        " each field in place of them"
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

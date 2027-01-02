from enum import StrEnum, auto
from string import ascii_uppercase
from typing import TYPE_CHECKING, Annotated, Self

from pydantic import Field, model_validator

from fryer.core.frozen import FrozenModel

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fryer.core.declaration import Source

# The parameters a pattern that reads a workbook's table reads: the name of
# the sheet a key's table is on, and the first cell of the table's header, as
# A6
SHEET = "sheet"
HEADER = "header"
# And whether the table's periods are columns, as a table that gains one each
# release has: every header cell but the id columns the table declares is a
# period, and the table is read as a row for each id and period, its period
# and its value in columns of these names
PERIOD_COLUMNS = "period_columns"
PERIOD = "period"
VALUE = "value"
ADDED = (PERIOD, VALUE)
# And, for such a table, the unit its figures are in, which each period's
# header cell may give in round brackets after the period, as 2016 (£ million)
# does, so a release that heads a period in another unit, whose figures would
# mean something else, fails the build
PERIOD_UNIT = "period_unit"
# And, for a table whose totals a blank row parts from its rows, the number of
# the row its rows start in: the rows between its header and that row are its
# totals, then the blank row. Right below the header when not given
FIRST_ROW = "first_row"
# And whether the row right below the header gives the unit of each column's
# figures, as the ONS writes (year), (£) or (%) under each header cell, so
# each column is named by its header cell and the unit below it, as one line,
# Entry rate (%), as a header cell that gives its unit on a line of its own
# is read, and a release that gives a column in another unit names no column
# the table declares; the header then takes both rows, so its rows, and any
# totals, start below the units
UNITS_ROW = "units_row"
# And, for a sheet named by its number, which a release may number otherwise
# under the same header, how its title reads, so a sheet holding another
# table fails: how it starts, then, after each gap, text that follows in
# order, a gap standing for what a release writes anew, as the years its
# figures cover; and for a table whose rows a line runs straight into, as a
# source line, with no blank row between, how that line starts
TITLE = "title"
GAP = "..."
FOOTER = "footer"
# And the declared column, if any, whose cells are periods written as people
# write them, each read as the period one time_format reads: less the notes in
# square brackets after it, as Aug 2026 [r], as a period's header cell is, and
# with a month's name, in capitals or in full, as JAN or June, as %b writes it
PERIOD_CELLS = "period_cells"
# And the declared column, if any, whose cells are each three months running,
# as the ONS's Labour Force Survey gives a period a month, each overlapping
# the last: its first and last month as %b writes each, a dash between, then
# a space and the last month's year, as Jan-Mar 1971 or Nov-Jan 2026, each
# read as the sheet writes it, its own period, less the number of a note run
# on after its year, as Jun-Aug 20111 gives note 1 after Jun-Aug 2011, and
# each ending in the month after the one above it, oldest first
ROLLING_PERIODS = "rolling_periods"
# And, for a table that holds rows whose key has an empty cell and that carry
# nothing, each figure empty or 0, as rows a source writes for flows it has no
# port for, how many it holds, each passed over, so a release that writes one
# more, or fills one in, fails the build. Read by the config-driven build
# alone, of the sheet's own rows, so a source of no table or of one with a
# build of its own gives none, nor does a source of period columns, whose
# rows are read as a row for each period
KEYLESS_ROWS = "keyless_rows"
# And, for a table whose rows of each kind are led by a row of their subtotal,
# which names no area, as it is none, so has an empty cell in its key, as
# MHCLG's live table 122 leads its districts of each kind, how many it holds,
# each passed over, whatever it carries, so a release that writes one more,
# gives one a key, or leaves the key of another row empty fails the build.
# Read by the config-driven build alone, of the sheet's own rows, before any
# is read as a row for each period, so a source of period columns may give it,
# and a source that counts its rows that carry nothing gives it not, as it
# passes over those too
KEYLESS_SUBTOTALS = "keyless_subtotals"
# And, for a table of period columns whose last period is followed, with no
# blank column between, by columns that are no period, as the change in the
# latest year, which a release renames as the year moves on, how each of
# those columns' header cells starts, each start parted from the next by a
# semicolon, as Change in the latest year; Percentage change in the latest
# year: every header cell but the id columns that starts so is left out, and
# no other, so none is read as a period and, as no start fits a period, no
# period is passed over. Read only where its periods are columns, as nothing
# else ends them
AFTER_PERIODS = "after_periods"
# And, for a table of period columns whose first period is preceded, with no
# blank column between, by columns that are no period, as the latest year's
# figure again, its share of the total and its changes, which a release
# renames as the year moves on, how each of those columns' header cells reads,
# each parted from the next by a semicolon, as a sheet's title reads: how it
# starts, then, after each gap, text that follows in order. Every header cell
# but the id columns that reads so is left out, and no other. A part led by a
# gap names a period's figures again, headed by the period, as 2023 emphasised
# (Mt) is by ... emphasised, which no start names without naming a year, so
# the build holds its gap to a period the table keeps and its figures to that
# period's, and passes over no period's figures unseen; any other part must
# name text no period's header holds, as a start of the columns after the
# periods must, and each gives a letter, so none is of a year's figures and
# brackets alone. Read only where its periods are columns, as nothing else
# starts them
BEFORE_PERIODS = "before_periods"
# What parts each text of a param that gives several, as a start of a column
# after the periods from the next
PARTED_BY = ";"
# And, for a table of period columns that gives periods of a second kind
# beside its own, each named by a month and a year, as the Home Office follows
# its calendar years with the years ending in the latest quarter, Year ending
# September 2026, or its stocks at each December's end with those at the end
# of September, Sep 2026, how each such period's header cell reads once its
# notes and unit are left out, as a time_format writes it: the words before
# its month, if any, then its month in full, as %B writes it, or as its first
# three letters, as %b does, then a space and its year, as %Y writes it, as
# Year ending %B %Y or %b %Y. Each is read as a row whose period is its year,
# the reader adding two columns of these names the table declares: the month
# as the header writes it, null for a period of the table's own kind, and true
# or false, whether the period is of the second kind, which keys the two kinds
# apart, as a key's columns are never null and a calendar year and the year
# ending in its December share a year. Read only where its periods are
# columns, as no other table's header names a period
MONTH_PERIODS = "month_periods"
PERIOD_MONTH = "period_month"
MONTH_NAMED = "month_named"
MONTH_ADDED = (PERIOD_MONTH, MONTH_NAMED)
# Every column the reader of period columns may add, so none is read from a
# header cell: the period and the value, and the two beside them for a period
# of a second kind
PERIOD_ADDED = (*ADDED, *MONTH_ADDED)
# What opens a code of a time_format, and the space and year that end the
# pattern
CODE_OPENS = "%"
YEAR_CODE = " %Y"
# And, for a table whose figures are written as text, as people write them:
# whether a comma parts the thousands of each figure, as 5,566, each column
# the table declares a number outside its key read less them, so a table that
# does not say so fails its cast where a comma appears, as before
FIGURE_COMMAS = "figure_commas"
# And, for a table of period columns, whether a period's cell may carry a
# revision's mark after its figure, as 51,995 [r], which the owners decided on
# 2026-12-31 is read as the figure, the mark kept, true or false, in a column
# of this name the reader adds beside the value: one figure a row, so one flag.
# A period whose header carries the mark among its notes, as July - September
# 2020 (Q2) [r], marks every figure of that period so, as step 16.2s settled
REVISION_MARKS = "revision_marks"
MARKED_REVISED = "marked_revised"
# And, for a sheet whose rows are read by more than one declaration, each its
# own, as one whose column of figures gives counts on some rows and a rate on
# others, each row's told by a label, as BUS08b's measures are: the column
# the table declares whose cell gives the label, which maps the labels the
# table reads, and the labels of the rows another declaration reads, each
# parted from the next by a semicolon, as Older passes per hundred eligible
# older people (Number) [note 4]. Each row that gives one is passed over, and
# no other, so a row of a label a release adds is read, for the column's map
# to refuse. Read by the config-driven build alone, of the sheet's own rows,
# before any is read as a row for each period
ROWS_ELSEWHERE = "rows_elsewhere"
ROWS_ELSEWHERE_BY = "rows_elsewhere_by"
# And, for a sheet whose rows come in groups, each led by a row of its own
# that names its group, as a table of people by age repeats its age bands
# under each group of people it counts, or a table of districts puts each
# combined authority's row before its districts, so no row's label is a key,
# nor says which group it is of, until it is read with its group: the column
# the table declares whose cell tells each group row, the labels that cell
# gives on them, in the order the groups come, each parted from the next by
# a semicolon, and the column the table declares whose cell of a group row
# names its group. Each row is read with the name of the group row at or
# above it, in a column of this name the reader adds and the table declares,
# a group row with its own, as it carries figures of its own. Read by the
# config-driven build alone, of the sheet's own rows, before any is passed
# over or read as a row for each period
GROUP_ROWS = "group_rows"
GROUP_ROWS_BY = "group_rows_by"
GROUP_NAMED_BY = "group_named_by"
GROUP_NAME = "group_name"
# And, where the source says, the labels of the rows each group row leads, in
# the column that tells the group rows: each group row's label, a colon, then
# the labels of its rows, each parted from the next by a bar, as Refugee: Main
# applicant | Dependant, each group parted from the next by a semicolon, a
# group row it does not name leading no row but its own. A row read with a
# group whose labels do not give its own fails the build, so a row a release
# moves to another group is not read with it unseen
GROUP_MEMBERS = "group_members"
MEMBERS_AFTER = ":"
MEMBERS_PARTED_BY = "|"
# What params.group_members is, as a refusal says
MEMBERS_SAY = (
    f"each group row's label, then {MEMBERS_AFTER} and the labels of the rows it"
    f" leads, parted by {MEMBERS_PARTED_BY}, each group parted from the next by"
    f" {PARTED_BY}"
)
# A cell is named as a sheet shows it: its column's letters, A to Z, then AA,
# AB and on, then its row's number, counting from 1
LETTERS = ascii_uppercase


class LayoutError(Exception):
    pass


class Cell(FrozenModel):
    # A cell by its place on a sheet, the first row's first column being 1, 1
    row: int = Field(ge=1)
    column: int = Field(ge=1)

    def reference(self) -> str:
        return f"{column_letters(column=self.column)}{self.row}"


# A sheet's title is its first cell, as an accessible statistics table puts it
TITLE_CELL = Cell(row=1, column=1)


class MonthWritten(StrEnum):
    # How the header cell of a period of the second kind writes its month: in
    # full, as %B writes it, or as its first three letters, as %b does
    IN_FULL = auto()
    SHORT = auto()


# Each by the code a time_format writes it with
MONTH_CODES = {"%B": MonthWritten.IN_FULL, "%b": MonthWritten.SHORT}


class MonthPeriods(FrozenModel):
    # How the header cell of a period of the second kind reads: these words,
    # then its month, written so, then a space and its year
    words: str
    month: MonthWritten


class SheetLayout(FrozenModel):
    # Where the config-driven build finds a key's table in its workbook: on the
    # sheet of this name, whose title reads so where one is given, its header
    # starting at this cell, with the units of its columns in the row below
    # where the source says, and its rows starting in the row of this number,
    # ending before a row blank across the table, or one that starts with the
    # footer where one is given
    sheet: str = Field(min_length=1)
    title: str | None = Field(min_length=1)
    header: Cell
    units_row: bool
    first_row: int
    footer: str | None = Field(min_length=1)

    def header_end(self) -> int:
        return _header_end(header=self.header, units_row=self.units_row)

    @model_validator(mode="after")
    def _rows_below_header(self) -> Self:
        # Below the header, and its units, so neither they nor what is above
        # them is read as a row
        if self.first_row <= self.header_end():
            units = _units_below(header=self.header, units_row=self.units_row)
            msg = (
                f"the first row, {self.first_row}, is not below the header in row"
                f" {self.header.row}{units}"
            )
            raise ValueError(msg)
        return self


def _header_end(*, header: Cell, units_row: bool) -> int:
    # The last row a header takes: its own, or the row of units below it
    return header.row + 1 if units_row else header.row


def _units_below(*, header: Cell, units_row: bool) -> str:
    # What a message says of a header's row of units, if it has one
    end = _header_end(header=header, units_row=units_row)
    return f" and its units in row {end}" if units_row else ""


class RowsElsewhere(FrozenModel):
    # The rows of a sheet another declaration reads, which the config-driven
    # build passes over: those whose cell of the column the table declares of
    # this name gives one of these labels, each as the sheet writes it
    column: str = Field(min_length=1)
    labels: tuple[Annotated[str, Field(min_length=1)], ...] = Field(min_length=1)


class GroupRows(FrozenModel):
    # The rows of a sheet that each lead a group of the rows below them, which
    # the config-driven build reads each row with: those whose cell of the
    # column the table declares of this name gives one of these labels, each
    # as the sheet writes them, the groups coming in their order, each group
    # named by its row's cell of the column the table declares of that name;
    # and, where the source names them, the labels of the rows each group row
    # leads, by its label, one it does not name leading none, or None where
    # it names none, so a row is read with the group above it whatever its
    # label
    column: str = Field(min_length=1)
    labels: tuple[Annotated[str, Field(min_length=1)], ...] = Field(min_length=1)
    named_by: str = Field(min_length=1)
    members: dict[str, tuple[Annotated[str, Field(min_length=1)], ...]] | None


def layout_of(*, source: Source) -> SheetLayout:
    sheet = source.params.get(SHEET)
    header = source.params.get(HEADER)
    if not (isinstance(sheet, str) and sheet and isinstance(header, str)):
        msg = (
            f"{source.fetch} needs params.{SHEET} and params.{HEADER}: the sheet a"
            " key's table is on, and the first cell of the table's header, as A6"
        )
        raise LayoutError(msg)
    return _layout(source=source, sheet=sheet, header=header)


def layout_on(*, source: Source, sheet: str) -> SheetLayout:
    # The layout the source gives its table, on the sheet of this name, as a
    # table read across several sheets is laid out alike on each
    header = source.params.get(HEADER)
    if not isinstance(header, str):
        msg = (
            f"{source.fetch} needs params.{HEADER}: the first cell of the table's"
            " header, as A6"
        )
        raise LayoutError(msg)
    return _layout(source=source, sheet=sheet, header=header)


def _layout(*, source: Source, sheet: str, header: str) -> SheetLayout:
    # Each caller has checked the header is given, so each path checks it once
    cell = cell_at(reference=header)
    units = _units_row_of(source=source)
    return SheetLayout(
        sheet=sheet,
        title=_title_of(source=source),
        header=cell,
        units_row=units,
        first_row=_first_row(source=source, header=cell, units_row=units),
        footer=text_of(
            source=source,
            name=FOOTER,
            says="how the line right below the table's rows starts",
        ),
    )


def _title_of(*, source: Source) -> str | None:
    # Its start is what refuses a sheet given another table, so a title that
    # starts with a gap, which any title fits, is refused
    title = text_of(source=source, name=TITLE, says="how the sheet's title reads")
    if title is not None and not title.partition(GAP)[0].strip():
        msg = (
            f"params.{TITLE} starts with how the sheet's title starts, before any"
            f" {GAP}, which tells a sheet given another table from it, not with a"
            f" gap: {title}"
        )
        raise LayoutError(msg)
    return title


def text_of(*, source: Source, name: str, says: str) -> str | None:
    # None when not given, so a source that does not give it reads its table as
    # every one did before
    text = source.params.get(name)
    if text is not None and not (isinstance(text, str) and text):
        msg = f"params.{name} is text: {says}"
        raise LayoutError(msg)
    return text


def _units_row_of(*, source: Source) -> bool:
    # False when not given, so a source that does not give it reads its header
    # from its own row alone, as every one did before
    return flag_of(
        source=source,
        name=UNITS_ROW,
        says="whether the row right below the header gives the unit of each"
        " column, as (£)",
    )


def _first_row(*, source: Source, header: Cell, units_row: bool) -> int:
    # Right below the header, and its units, when not given, so a source that
    # does not give it reads its table as every one did before
    end = _header_end(header=header, units_row=units_row)
    if FIRST_ROW not in source.params:
        return end + 1
    first = source.params[FIRST_ROW]
    # Past the blank row below the header at least, so a row is passed over;
    # true is no number, though Python takes it for 1
    if isinstance(first, bool) or not isinstance(first, int) or first < end + 2:
        units = _units_below(header=header, units_row=units_row)
        msg = (
            f"params.{FIRST_ROW} is the number of the row the table's rows start"
            " in, below its totals and the blank row that parts them from its"
            f" rows: a whole number, from {end + 2} for a header in row"
            f" {header.row}{units}"
        )
        raise LayoutError(msg)
    return first


def period_columns_of(*, source: Source) -> bool:
    # False when not given, so a source that does not give it reads its table
    # as it is laid out, as every one did before
    return flag_of(
        source=source,
        name=PERIOD_COLUMNS,
        says="whether each header cell but the id columns the table declares is a"
        " period",
    )


def figure_commas_of(*, source: Source) -> bool:
    # False when not given, so a figure is read as it is written, as before
    return flag_of(
        source=source,
        name=FIGURE_COMMAS,
        says="whether a comma parts the thousands of each of the table's figures,"
        " as 5,566",
    )


def revision_marks_of(*, source: Source) -> bool:
    # False when not given, so a figure is read as it is written, as before
    return flag_of(
        source=source,
        name=REVISION_MARKS,
        says="whether a period's cell may carry a revision's mark after its figure,"
        " as 51,995 [r]",
    )


def flag_of(*, source: Source, name: str, says: str) -> bool:
    flag = source.params.get(name, False)
    if not isinstance(flag, bool):
        msg = f"params.{name} is true or false: {says}"
        raise LayoutError(msg)
    return flag


def period_unit_of(*, source: Source) -> str | None:
    # None when not given, so what stands in round brackets after a period is
    # left out whatever it is, as a footnote, 2020(3), is
    unit = text_of(
        source=source,
        name=PERIOD_UNIT,
        says="the unit the table's figures are in, as each period's header cell"
        " gives it in round brackets after the period",
    )
    # A header's unit is read less the spaces at its ends, so one declared with
    # them would match no header, and every period giving it would fail
    if unit is not None and unit != unit.strip():
        msg = (
            f"params.{PERIOD_UNIT} has no space at either end, as a unit a"
            f" period's header gives is read without them: '{unit}'"
        )
        raise LayoutError(msg)
    return unit


def period_cells_of(*, source: Source) -> str | None:
    # None when not given, so every cell is read as it is written, as before
    return text_of(
        source=source,
        name=PERIOD_CELLS,
        says="the name of the column the table declares",
    )


def rolling_periods_of(*, source: Source) -> str | None:
    # None when not given, so every cell is read as it is written, as before
    return text_of(
        source=source,
        name=ROLLING_PERIODS,
        says="the name of the column the table declares",
    )


def keyless_rows_of(*, source: Source) -> int | None:
    return _count_of(
        source=source,
        name=KEYLESS_ROWS,
        says="have an empty cell in their key and carry nothing",
    )


def keyless_subtotals_of(*, source: Source) -> int | None:
    return _count_of(
        source=source,
        name=KEYLESS_SUBTOTALS,
        says="have an empty cell in their key and are subtotals of others",
    )


def _count_of(*, source: Source, name: str, says: str) -> int | None:
    # None when not given, so every row is read, as before
    if name not in source.params:
        return None
    count = source.params[name]
    # True is no number, though Python takes it for 1
    if isinstance(count, bool) or not isinstance(count, int) or count < 1:
        msg = (
            f"params.{name} is how many rows of the table {says}, each passed"
            " over: a whole number, from 1"
        )
        raise LayoutError(msg)
    return count


def after_periods_of(*, source: Source) -> tuple[str, ...] | None:
    # None when not given, so every header cell but the id columns is a
    # period, as before
    starts = parted_of(
        source=source,
        name=AFTER_PERIODS,
        says="how each column after the periods starts, the starts",
        empty="which every header cell starts with",
    )
    if starts is None:
        return None
    _refuse_without_period_columns(
        source=source,
        name=AFTER_PERIODS,
        says="where the periods of a table of period columns end",
    )
    return starts


def before_periods_of(*, source: Source) -> tuple[str, ...] | None:
    # None when not given, so every header cell but the id columns is a
    # period, as before
    parts = parted_of(
        source=source,
        name=BEFORE_PERIODS,
        says="how each column before the periods reads, as a title does, around"
        f" each {GAP},",
        empty="which every header cell reads as",
    )
    if parts is None:
        return None
    # A part of gaps alone, which every header cell reads as, or one of no
    # letter, as ...15 or ...(, which a year's figures and brackets fit, each
    # period among them
    unlettered = [
        part
        for part in parts
        if not any(each.isalpha() for each in part.replace(GAP, ""))
    ]
    if unlettered:
        msg = (
            f"params.{BEFORE_PERIODS} gives a part with no letter outside its"
            f" {GAP}, which a year's header cell may read as by its figures and"
            " brackets, or every header cell by a gap alone, so would pass"
            f" periods over: {unlettered[0]}"
        )
        raise LayoutError(msg)
    _refuse_without_period_columns(
        source=source,
        name=BEFORE_PERIODS,
        says="where the periods of a table of period columns start",
    )
    return parts


def _refuse_without_period_columns(*, source: Source, name: str, says: str) -> None:
    # A param of a table's periods that no other table has, so it would be
    # left unread; says what it says of them
    if not period_columns_of(source=source):
        msg = (
            f"params.{name} says {says}, so is given only beside"
            f" params.{PERIOD_COLUMNS} = true"
        )
        raise LayoutError(msg)


def reads_as(*, text: str, pattern: str) -> bool:
    """Whether text reads as a param that may give gaps says it does.

    How it starts, then each part after a gap, each after the last, a gap
    standing for what a release writes anew, as the years a sheet's title
    says its figures cover, or the year that heads a column before the
    periods.
    """
    return gaps_read(text=text, pattern=pattern) is not None


def gaps_read(*, text: str, pattern: str) -> tuple[str, ...] | None:
    """Read what each gap of a param that may give gaps stands for in text.

    Read as reads_as reads it: each gap the text up to where the part after
    it is first found, and a gap last the rest of the text; None where the
    text does not read as the param says.
    """
    start, *parts = pattern.split(GAP)
    if not text.startswith(start):
        return None
    at = len(start)
    gaps: list[str] = []
    for place, part in enumerate(parts):
        last = place == len(parts) - 1
        found = len(text) if last and not part else text.find(part, at)
        if found < 0:
            return None
        gaps.append(text[at:found])
        at = found + len(part)
    return tuple(gaps)


def month_periods_of(*, source: Source) -> MonthPeriods | None:
    # None when not given, so every period is of the table's own kind, as
    # before. Read as one line, as a header cell is, so it is declared as the
    # cell reads
    text = text_of(
        source=source,
        name=MONTH_PERIODS,
        says="how the header cell of a period of the second kind reads, as Year"
        " ending %B %Y",
    )
    if text is None:
        return None
    pattern = one_line(text=text)
    before = pattern.removesuffix(YEAR_CODE)
    found = [
        MonthPeriods(words=before.removesuffix(code), month=month)
        for code, month in MONTH_CODES.items()
        if pattern.endswith(YEAR_CODE) and before.endswith(code)
    ]
    # The year's code last, the month's right before it, and no other code
    if not (found and CODE_OPENS not in found[0].words):
        msg = (
            f"params.{MONTH_PERIODS} reads as the header cell of a period of the"
            " second kind does, as a time_format writes it: the words before its"
            " month, if any, then %B or %b, then a space and %Y, as Year ending"
            f" %B %Y or %b %Y, and no other code: {text}"
        )
        raise LayoutError(msg)
    _refuse_without_period_columns(
        source=source,
        name=MONTH_PERIODS,
        says="how a table of period columns heads its periods of a second kind",
    )
    return found[0]


def rows_elsewhere_of(*, source: Source) -> RowsElsewhere | None:
    # None when neither is given, so every row is read, as before
    column = text_of(
        source=source,
        name=ROWS_ELSEWHERE_BY,
        says="the name of the column the table declares whose label tells the"
        " rows another declaration reads",
    )
    labels = labels_of(
        source=source,
        name=ROWS_ELSEWHERE,
        says="the labels of the rows another declaration reads",
    )
    if column is None and labels is None:
        return None
    if column is None or labels is None:
        msg = (
            f"params.{ROWS_ELSEWHERE} and params.{ROWS_ELSEWHERE_BY} are given"
            " together: the labels of the rows another declaration reads, and the"
            " column the table declares that gives them"
        )
        raise LayoutError(msg)
    return RowsElsewhere(column=column, labels=labels)


def group_rows_of(*, source: Source) -> GroupRows | None:
    # None when none is given, so no row leads a group, as before
    column = text_of(
        source=source,
        name=GROUP_ROWS_BY,
        says="the name of the column the table declares whose label tells each"
        " group row",
    )
    labels = labels_of(
        source=source,
        name=GROUP_ROWS,
        says="the labels of the group rows, in the order the groups come",
    )
    named_by = text_of(
        source=source,
        name=GROUP_NAMED_BY,
        says="the name of the column the table declares whose cell of a group row"
        " names its group",
    )
    members = text_of(source=source, name=GROUP_MEMBERS, says=MEMBERS_SAY)
    if column is None and labels is None and named_by is None:
        if members is not None:
            msg = (
                f"params.{GROUP_MEMBERS} names the rows each group row leads, so"
                f" is given only with params.{GROUP_ROWS}, params.{GROUP_ROWS_BY}"
                f" and params.{GROUP_NAMED_BY}"
            )
            raise LayoutError(msg)
        return None
    if column is None or labels is None or named_by is None:
        msg = (
            f"params.{GROUP_ROWS}, params.{GROUP_ROWS_BY} and params.{GROUP_NAMED_BY}"
            " are given together: the labels of the group rows, the column the"
            " table declares that gives them, and the column whose cell of a"
            " group row names its group"
        )
        raise LayoutError(msg)
    # The groups come in the labels' order, which a label given twice leaves
    # unsaid
    repeated = sorted({label for label in labels if labels.count(label) > 1})
    if repeated:
        msg = (
            f"params.{GROUP_ROWS} gives {parted(texts=repeated)} more than once,"
            " where it gives the labels of the group rows in the order the groups"
            " come"
        )
        raise LayoutError(msg)
    return GroupRows(
        column=column,
        labels=labels,
        named_by=named_by,
        members=None if members is None else _members_of(text=members, labels=labels),
    )


def _members_of(*, text: str, labels: tuple[str, ...]) -> dict[str, tuple[str, ...]]:
    # Each group row's label, then the labels of the rows it leads, each less
    # the spaces at its ends, as a text cell is read
    members: dict[str, tuple[str, ...]] = {}
    for part in text.split(PARTED_BY):
        group, after, rows = part.partition(MEMBERS_AFTER)
        led = tuple(row.strip() for row in rows.split(MEMBERS_PARTED_BY))
        if not after or group.strip() not in labels or not all(led):
            msg = (
                f"params.{GROUP_MEMBERS} is {MEMBERS_SAY}, each group a group row"
                f" params.{GROUP_ROWS} names, and none of the labels empty: {part}"
            )
            raise LayoutError(msg)
        named = group.strip()
        if named in members or len(set(led)) != len(led):
            msg = (
                f"params.{GROUP_MEMBERS} gives the rows {named} leads more than"
                f" once, or one of them twice: {part}"
            )
            raise LayoutError(msg)
        leading = sorted(set(led) & set(labels))
        if leading:
            msg = (
                f"params.{GROUP_MEMBERS} gives {parted(texts=leading)} among the"
                f" rows {named} leads, a group row's label, which leads a group of"
                " its own"
            )
            raise LayoutError(msg)
        members[named] = led
    return members


def labels_of(*, source: Source, name: str, says: str) -> tuple[str, ...] | None:
    # A param of labels parted by semicolons, None when not given. Each label
    # less the spaces at its ends, as a text cell is read, so the spaces
    # beside a semicolon are no part of it; says names the labels
    text = text_of(source=source, name=name, says=f"{says}, parted by {PARTED_BY}")
    if text is None:
        return None
    labels = tuple(label.strip() for label in text.split(PARTED_BY))
    if not all(labels):
        msg = (
            f"params.{name} is {says}, parted by {PARTED_BY}, and none of them"
            f" empty: {text}"
        )
        raise LayoutError(msg)
    return labels


def parted(*, texts: Sequence[str]) -> str:
    # Several texts of a param, as a message names them, each parted from the
    # next as the param parts them
    return f"{PARTED_BY} ".join(texts)


def parted_of(
    *, source: Source, name: str, says: str, empty: str
) -> tuple[str, ...] | None:
    # A param of texts parted by semicolons, None when not given. Each part
    # as one line, as a header cell is read, so a part is declared as the
    # cell reads; says names the parts, and empty why none may be empty
    text = text_of(source=source, name=name, says=f"{says} parted by {PARTED_BY}")
    if text is None:
        return None
    parts = tuple(one_line(text=part) for part in text.split(PARTED_BY))
    if not all(parts):
        msg = (
            f"params.{name} is {says} parted by {PARTED_BY}, and none of"
            f" them empty, {empty}: {text}"
        )
        raise LayoutError(msg)
    return parts


def one_line(*, text: str) -> str:
    # A header cell, or what a param says one reads, its runs of whitespace,
    # line breaks among them, one space, so a header written over lines, or
    # with spaces doubled, is declared as it reads
    return " ".join(text.split())


def cell_at(*, reference: str) -> Cell:
    # Written as a sheet shows it, so a cell has one name: upper case letters,
    # then a row's number with no zero before it
    row = reference.lstrip(LETTERS)
    letters = reference.removesuffix(row)
    if not (letters and row.isascii() and row.isdigit() and not row.startswith("0")):
        msg = (
            f"{reference!r} is not a cell: its column's letters, then its row's"
            " number, as A6"
        )
        raise LayoutError(msg)
    return Cell(row=int(row), column=column_number(letters=letters))


def column_number(*, letters: str) -> int:
    number = 0
    for letter in letters:
        number = number * len(LETTERS) + LETTERS.index(letter) + 1
    return number


def column_letters(*, column: int) -> str:
    letters = ""
    left = column
    while left:
        left, place = divmod(left - 1, len(LETTERS))
        letters = LETTERS[place] + letters
    return letters

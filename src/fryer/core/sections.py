from typing import TYPE_CHECKING

from pydantic import Field

from fryer.core.financial_years import financial_written
from fryer.core.frozen import FrozenModel
from fryer.core.sheet_layout import (
    PERIOD,
    SHEET,
    Cell,
    LayoutError,
    cell_at,
    flag_of,
    parted_of,
    text_of,
)

if TYPE_CHECKING:
    from datetime import date

    from fryer.core.declaration import Source

# The params of a source of publications whose file holds its table in
# sections, as NHS England's VTE risk assessment to 2019-20 holds its acute
# trusts apart from its independent providers. Each section is led by a row
# whose first field is its label, and which names a period over each group of
# columns in the group's first field, then a row naming the columns, each
# group's alike, then its rows, and last a row of its total, whose label is
# in any of the fields before the first group, its id fields. The labels are
# given as those rows write them, parted by a semicolon, as Acute Trusts;
# Independent Providers
SECTIONS = "sections"
# And how the row that ends each section's rows writes its label, in any of
# its id fields, as TOTAL, or TOTAL; Total where files write it either way:
# the section's total, passed over, as it is the sum of the rows kept
SECTION_TOTAL = "section_total"
# And how the period of each group of columns that totals the others starts,
# as Quarter, the starts parted by a semicolon: each such group is passed
# over, as its figures are the periods' summed
PERIOD_TOTALS = "period_totals"
# And the declared columns whose figures are written as percentages, each with
# a percent sign after its number, as 95.60%, parted by a semicolon: each
# figure is read as the number before its sign, as the source gives it
PERCENTAGES = "percentages"
PERCENT_SIGN = "%"
# And the texts a provider's row may give in place of a period's figures, as
# - or Nil return, parted by a semicolon: a group whose fields each give the
# same one is read with its figures null and that text beside them, so what
# the file says of the period is kept, not read as a figure missing
MARKS = "marks"
# And, for a workbook, as NHS England's VTE risk assessment to 2011-12's
# second quarter is, params.sheet, the name of the sheet its sections are on,
# as a spreadsheet's source names its sheet, whose cells are read as a file's
# fields, each row of the sheet a row of the file; a file of text where not
# given. A mark merged over a group's cells reads in its first cell alone, so
# a sheet's group may give its mark there, the others blank. Where each
# quarter's workbook names the sheet by its quarter, as Q2 2010-11 VTE risk
# assessments, its name gives fryer's codes of a financial year in place of
# the quarter's, as Q{financial_quarter} {financial_year} VTE risk
# assessments, each written for the quarter the key's period starts in

# And whether each section's periods are on a row of their own, right below
# the row of its label alone, rather than on that row after it, the row
# naming its columns below them; false where not given
PERIODS_BELOW = "periods_below"
# And, where they are, whether the id columns are named on the row of the
# periods, before them, each name merged over that row and the one below, so
# read in its first, as NHS England's VTE risk assessment of 2010-11 names
# Org Code and Org Name, rather than on the row below, which then names the
# groups' columns alone, its id fields blank; false where not given
IDS_BESIDE_PERIODS = "ids_beside_periods"
# And whether each group's period names its month alone, as July, rather than
# with its year, as 2010-11's workbooks head their months: each is read as
# that month of the key's period, with the year it is of there, as July 2010,
# as a period that names its year is written, so a column declared by %B %Y
# reads either, and one that names no month of the key's period fails; false
# where not given. A group passed over by params.period_totals is not read
MONTHS_WITHOUT_YEAR = "months_without_year"
# And the labels of the sections that give no total, parted by a semicolon,
# as a section of a single provider may give none: its rows end at the first
# blank row, or the next section or the file's end, and a total among them
# fails
UNTOTALLED_SECTIONS = "untotalled_sections"
# And how the row after the last section writes its label in its first field,
# as All providers of NHS funded acute care, the labels parted by a
# semicolon: England's figures, passed over as the sum of the sections', and
# below it the file's notes, each a row of text in its first field alone.
# Where not given, every row after the last section is blank
AFTER_SECTIONS = "after_sections"
# And a block of cells beside the sections, as AA7:AB16, passed over, as each
# of its rows gives again what a row of a section gives in its id fields, as
# a key of the codes of the areas the rows name beside them; a row of it that
# no section's row gives fails, and so does the block holding nothing, as what
# it named may have moved
BESIDE_SECTIONS = "beside_sections"
# What parts the two cells of a block, as a sheet writes one
BLOCK_PARTED_BY = ":"
# The columns the reader adds: the label of each row's section, and each
# figure's period, as its group's heading names it, by the name a spreadsheet
# of period columns gives its period too; and where the source gives marks,
# the mark each group gives in place of its figures, null where it gives them
SECTION = "section"
SECTION_COLUMNS = (SECTION, PERIOD)
MARK = "mark"
# Each param, for a refusal to name where none is read; params.sheet names a
# spreadsheet's sheet too, so is refused of publications alone, by
# fryer.core.fetch_pattern
PARAMS = (
    SECTIONS,
    SECTION_TOTAL,
    PERIOD_TOTALS,
    PERCENTAGES,
    MARKS,
    PERIODS_BELOW,
    IDS_BESIDE_PERIODS,
    MONTHS_WITHOUT_YEAR,
    UNTOTALLED_SECTIONS,
    AFTER_SECTIONS,
    BESIDE_SECTIONS,
)


class Block(FrozenModel):
    # A block of a sheet's cells, from its first cell to its last, both in it
    first: Cell
    last: Cell

    def reference(self) -> str:
        return f"{self.first.reference()}{BLOCK_PARTED_BY}{self.last.reference()}"


class Sections(FrozenModel):
    # How a file in sections is read: the label leading each section, the
    # labels of the row of each section's total, how the period of each group
    # of columns of totals starts, the columns written as percentages, the
    # texts written in place of a period's figures, the sheet of a workbook
    # the sections are on, whether each section's periods are on a row below
    # its label, and its id columns named beside them, whether each period
    # names its month alone, the sections that give no total, the labels of
    # the row after the last section, and a block of cells beside the sections
    labels: tuple[str, ...] = Field(min_length=1)
    totals: tuple[str, ...] = Field(min_length=1)
    period_totals: tuple[str, ...]
    percentages: tuple[str, ...]
    marks: tuple[str, ...]
    sheet: str | None = Field(min_length=1)
    periods_below: bool
    ids_beside_periods: bool
    months_without_year: bool
    untotalled: tuple[str, ...]
    after: tuple[str, ...]
    beside: Block | None


def sections_of(*, source: Source) -> Sections | None:
    # None where the source gives no sections, so its file is read by its
    # header row or by position, as before. Each part of a param as one line,
    # as the reader reads a field it is held to
    labels = parted_of(
        source=source,
        name=SECTIONS,
        says="the label leading each section, the labels",
        empty="as a blank field leads no section",
    )
    if labels is None:
        given = [f"params.{name}" for name in PARAMS if name in source.params]
        if given:
            msg = (
                f"{', '.join(given)} says how a file in sections is read, so is"
                f" given only beside params.{SECTIONS}"
            )
            raise LayoutError(msg)
        return None
    repeated = sorted({label for label in labels if labels.count(label) > 1})
    if repeated:
        msg = f"params.{SECTIONS} names {', '.join(repeated)} more than once"
        raise LayoutError(msg)
    says = (
        "the labels the row that ends each section's rows, its total, gives in"
        " any of its id fields, as TOTAL"
    )
    totals = parted_of(
        source=source,
        name=SECTION_TOTAL,
        says=says,
        empty="as a blank field ends no section",
    )
    if totals is None:
        msg = f"params.{SECTION_TOTAL} is {says}, which a file in sections gives"
        raise LayoutError(msg)
    after = _after_of(source=source, labels=labels, totals=totals)
    periods_below = flag_of(
        source=source,
        name=PERIODS_BELOW,
        says="whether each section's periods are on a row of their own, below its"
        " label",
    )
    return Sections(
        labels=labels,
        totals=totals,
        period_totals=parted_of(
            source=source,
            name=PERIOD_TOTALS,
            says="how the period of each group of columns of totals starts, the starts",
            empty="which every period starts with",
        )
        or (),
        percentages=parted_of(
            source=source,
            name=PERCENTAGES,
            says="the name of each column written as percentages, the names",
            empty="as no column is named so",
        )
        or (),
        marks=parted_of(
            source=source,
            name=MARKS,
            says="each text written in place of a period's figures, the texts",
            empty="as a blank field is no figure",
        )
        or (),
        sheet=text_of(
            source=source,
            name=SHEET,
            says="the name of the sheet of a workbook the sections are on",
        ),
        periods_below=periods_below,
        ids_beside_periods=_ids_beside_of(source=source, periods_below=periods_below),
        months_without_year=flag_of(
            source=source,
            name=MONTHS_WITHOUT_YEAR,
            says="whether each group's period names its month alone, as July",
        ),
        untotalled=_untotalled_of(source=source, labels=labels),
        after=after,
        beside=_beside_of(source=source),
    )


def sheet_of(*, sections: Sections, first_day: date) -> str | None:
    # The sheet a key's workbook holds its sections on, its name's codes of a
    # financial year written for the quarter the key's period starts in
    if sections.sheet is None:
        return None
    return financial_written(text=sections.sheet, day=first_day)


def _ids_beside_of(*, source: Source, periods_below: bool) -> bool:
    # Only where the periods are on a row of their own, the label's row
    # holding nothing else for them to be beside
    beside = flag_of(
        source=source,
        name=IDS_BESIDE_PERIODS,
        says="whether the id columns are named on the row of the periods",
    )
    if beside and not periods_below:
        msg = (
            f"params.{IDS_BESIDE_PERIODS} says the id columns are named on the row"
            f" of the periods, below a section's label, so is true only beside"
            f" params.{PERIODS_BELOW}"
        )
        raise LayoutError(msg)
    return beside


def _untotalled_of(*, source: Source, labels: tuple[str, ...]) -> tuple[str, ...]:
    # Each a section's label, so no section is said to give no total unread
    untotalled = (
        parted_of(
            source=source,
            name=UNTOTALLED_SECTIONS,
            says="the label of each section that gives no total, the labels",
            empty="as a blank field leads no section",
        )
        or ()
    )
    unled = [label for label in untotalled if label not in labels]
    if unled:
        msg = (
            f"params.{UNTOTALLED_SECTIONS} names {', '.join(unled)}, which leads"
            f" no section params.{SECTIONS} names"
        )
        raise LayoutError(msg)
    return untotalled


def _after_of(
    *, source: Source, labels: tuple[str, ...], totals: tuple[str, ...]
) -> tuple[str, ...]:
    # None a section's label or a total's, which the row would be read as
    after = (
        parted_of(
            source=source,
            name=AFTER_SECTIONS,
            says="how the row after the last section writes its label, the labels",
            empty="as a blank field is no row's label",
        )
        or ()
    )
    read = [label for label in after if label in labels or label in totals]
    if read:
        msg = (
            f"params.{AFTER_SECTIONS} names {', '.join(read)}, which params.{SECTIONS}"
            f" or params.{SECTION_TOTAL} names too, so the row would be read as both"
        )
        raise LayoutError(msg)
    return after


def _beside_of(*, source: Source) -> Block | None:
    says = "a block of cells beside the sections, its first and last, as AA7:AB16"
    text = text_of(source=source, name=BESIDE_SECTIONS, says=says)
    if text is None:
        return None
    # Its two cells parted as a sheet parts them; a text of one cell is read
    # as the first, and nothing as the last, which is no cell
    first, _, last = text.partition(BLOCK_PARTED_BY)
    try:
        block = Block(first=cell_at(reference=first), last=cell_at(reference=last))
    except LayoutError as error:
        msg = f"params.{BESIDE_SECTIONS} is {says}: {error}"
        raise LayoutError(msg) from error
    # Its first cell above and left of its last, or the same, so it holds a cell
    if block.first.row > block.last.row or block.first.column > block.last.column:
        msg = (
            f"params.{BESIDE_SECTIONS} is {says}, its first cell above and left of"
            f" its last: {text}"
        )
        raise LayoutError(msg)
    return block

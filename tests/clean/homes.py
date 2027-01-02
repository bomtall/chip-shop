from dataclasses import dataclass
from typing import TYPE_CHECKING

from fryer.clean.sheet_periods import period_rows
from fryer.core.sheet_layout import Cell, SheetLayout
from tests.clean.sheet_tables import read_sheet_table
from tests.core.workbooks import Sheet, Value, workbook

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    import polars as pl

    from fryer.core.declaration import Table
    from fryer.core.workbook import WorkbookFormat

# A synthetic table of a column a year, as GOV.UK and the ONS publish many:
# a title above the header, the columns that name an area, a column for each
# year, headed by a number or by text, and a column of notes after them. A
# value may be a marker for none, or empty where an area has no value yet
SHEET = "Table_2"
HEADER = Cell(row=3, column=1)
# Where the reader finds it: its rows right below its header
LAYOUT = SheetLayout(
    sheet=SHEET,
    title=None,
    header=HEADER,
    units_row=False,
    first_row=HEADER.row + 1,
    footer=None,
)
ABOVE: dict[str, Value] = {
    "A1": "Table 2: Synthetic homes by area and year",
    "A2": "Some cells refer to notes, which can be found in the Notes worksheet.",
}


@dataclass(frozen=True, kw_only=True)
class Column:
    # A column of the table: its header cell, then its cells down, None empty
    header: Value
    cells: tuple[Value | None, ...]


CODES = Column(header="Area code", cells=("E99000001", "E99000002", "E99000003"))
NAMES = Column(
    header="Area name", cells=("Fixtureland", "Fixture-on-Sea", "Fixture Vale")
)
YEARS = (
    Column(header=2015, cells=(1200, "[x]", None)),
    Column(header=2016, cells=(1250, "..", "[c]")),
    Column(header="2017", cells=(1300, 655, "[z]")),
)
NOTES = Column(header="Notes", cells=("[note 1]", None, "[note 2]"))
COLUMNS = (CODES, NAMES, *YEARS, NOTES)
# The columns a release may give after the last year, which are no period:
# the change in the latest year and its percentage, each headed by the years
# it spans, so renamed as the year moves on
CHANGE = Column(header="Change 2016 to 2017 [r]", cells=(50, "[x]", "[x]"))
PERCENTAGE = Column(
    header="Percentage change 2016 to 2017 (%)", cells=(0.04, "[x]", "[x]")
)
AFTER_YEARS = (CHANGE, PERCENTAGE)
# The columns a release may give before the first year, which are no period:
# the latest year's figure again, headed by the year, its share of all the
# areas' homes and its change since the first year, each headed by the years
# it is of, so renamed as the year moves on
EMPHASISED = Column(header="2017 emphasised (dwellings)", cells=(1300, 655, "[z]"))
SHARE = Column(header="Share of all homes 2017", cells=(0.66, 0.34, "[z]"))
SINCE = Column(header="Percentage change 2015 to 2017 (%)", cells=(0.08, "[x]", "[x]"))
BEFORE_YEARS = (EMPHASISED, SHARE, SINCE)
# The periods of a second kind a release may give after the last year, each
# named by its month and year: the years ending in a month, as the Home Office
# follows its calendar years with those ending in the latest quarter, one
# ending in December, of the same year as a calendar year, with a note
YEARS_ENDING = (
    Column(header="Year ending September 2016", cells=(1240, "[x]", None)),
    Column(header="Year ending December 2017 [p]", cells=(1300, 655, "[z]")),
)
# The table as the reader gives it, a row for each area and year with a
# value or a marker, and none for the empty cell, each as text
FIRST = {"Area code": "E99000001", "Area name": "Fixtureland", "Notes": "[note 1]"}
SECOND = {"Area code": "E99000002", "Area name": "Fixture-on-Sea", "Notes": None}
THIRD = {"Area code": "E99000003", "Area name": "Fixture Vale", "Notes": "[note 2]"}
ROWS = [
    {**FIRST, "period": "2015", "value": "1200"},
    {**FIRST, "period": "2016", "value": "1250"},
    {**FIRST, "period": "2017", "value": "1300"},
    {**SECOND, "period": "2015", "value": "[x]"},
    {**SECOND, "period": "2016", "value": ".."},
    {**SECOND, "period": "2017", "value": "655"},
    {**THIRD, "period": "2016", "value": "[c]"},
    {**THIRD, "period": "2017", "value": "[z]"},
]


def laid_out(*, columns: Sequence[Column]) -> dict[str, Value]:
    # The title, then the columns side by side from the header's cell
    cells = dict(ABOVE)
    for place, column in enumerate(columns):
        for row, value in enumerate((column.header, *column.cells)):
            if value is not None:
                cell = Cell(row=HEADER.row + row, column=HEADER.column + place)
                cells[cell.reference()] = value
    return cells


def homes(*, form: WorkbookFormat, columns: Sequence[Column]) -> bytes:
    return workbook(
        form=form, sheets=[Sheet(name=SHEET, cells=laid_out(columns=columns))]
    )


def read_homes(
    *, tmp_path: Path, form: WorkbookFormat, columns: Sequence[Column]
) -> pl.LazyFrame:
    # The table of these columns as the reader gives it, as text
    path = tmp_path / f"book.{form}"
    path.write_bytes(homes(form=form, columns=columns))
    return read_sheet_table(path=path, layout=LAYOUT)


def long_rows(
    *, table: Table, raw: pl.LazyFrame, unit: str | None
) -> list[dict[str, str | None]]:
    # Read as a row for each id and period, each a record, in the unit given,
    # with the marks of its period's header the table declares columns of
    read = period_rows(table=table, raw=raw, unit=unit)
    return read.collect().to_dicts()

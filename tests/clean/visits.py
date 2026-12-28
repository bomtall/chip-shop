from datetime import date
from typing import TYPE_CHECKING

from tests.core.workbooks import Sheet, Value, workbook

if TYPE_CHECKING:
    from fryer.core.workbook import WorkbookFormat

# A synthetic workbook laid out as an accessible statistics table is: a cover
# sheet, then the table's sheet, with a title and notes above its header,
# whose cells may be written over lines, then its rows to the sheet's end
SHEET = "Table_1"
HEADER = "A4"
COVER = Sheet(
    name="Cover", cells={"A1": "Synthetic visits", "A2": "Synthetic data alone."}
)
ABOVE: dict[str, Value] = {
    "A1": "Table 1: Synthetic visits by site and month",
    "A2": "This worksheet contains one table.",
    "A3": "Some cells refer to notes [note 1].",
}
HEADING: dict[str, Value] = {
    "A4": "Site",
    "B4": "Month",
    "C4": "Visits\n\n[note 1]",
    "D4": "Share  of total ",
}
ROWS: dict[str, Value] = {
    "A5": "Fixtureland Museum",
    "B5": date(2024, 1, 1),
    "C5": 1200,
    "D5": 0.25,
    "A6": "Fixture-on-Sea Gallery",
    "B6": date(2024, 1, 1),
    "C6": "[x]",
    "D6": "..",
    "A7": "Fixtureland Museum",
    "B7": date(2024, 2, 1),
    "C7": 1300,
}
CELLS = {**ABOVE, **HEADING, **ROWS}
# The table as the reader gives it, each header cell's name as one line
TABLE = {
    "Site": ["Fixtureland Museum", "Fixture-on-Sea Gallery", "Fixtureland Museum"],
    "Month": ["2024-01-01", "2024-01-01", "2024-02-01"],
    "Visits [note 1]": ["1200", "[x]", "1300"],
    "Share of total": ["0.25", "..", None],
}
# As each is served
MEDIA_TYPES = {
    "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "ods": "application/vnd.oasis.opendocument.spreadsheet",
}


def visits(
    *, form: WorkbookFormat, cells: dict[str, Value], merged: tuple[str, ...]
) -> bytes:
    # The cover, then the table's sheet holding these cells
    return workbook(
        form=form, sheets=[COVER, Sheet(name=SHEET, cells=cells, merged=merged)]
    )

import math
import struct
from datetime import date
from typing import TYPE_CHECKING

import pytest

from fryer.clean.error import CleanError
from fryer.clean.sheet_table import read_sheet
from fryer.clean.unread_cells import NAN
from fryer.clean.xls_unread import UNKEPT, xls_unread
from tests.core.workbooks import (
    BOOLERR,
    CAPPED,
    ERROR_CODES,
    GENERAL_XF,
    LABELSST,
    Error,
    Formatted,
    Formula,
    Sheet,
    days_since_epoch,
    xls,
)

if TYPE_CHECKING:
    from pathlib import Path

SHEET = "Table 1"
SHEETS = [
    Sheet(
        name="Cover",
        cells={"A1": Error(text="#REF!"), "A2": Formula(formula="1/0", value=None)},
    ),
    Sheet(
        name=SHEET,
        cells={
            "A1": "Rate",
            "B1": 2.5,
            "A2": Error(text="#N/A"),
            "B2": Formula(formula="B1*2", value=5.0),
            "C3": Formula(formula="B1*3", value=None),
            "A4": True,
            "B4": Error(text="#DIV/0!"),
        },
    ),
]
DAY = date(2024, 1, 31)


def _found(*, data: bytes) -> list[str]:
    return [each.reference for each in xls_unread(data=data, sheet=SHEET).unread]


def test_an_error_or_a_formula_kept_as_no_text_is_found() -> None:
    # In the sheet read alone, not the cover's, row by row
    found = xls_unread(data=xls(sheets=SHEETS), sheet=SHEET).unread

    assert [each.reference for each in found] == ["A2", "C3", "B4"]
    assert {each.holds for each in found} == {UNKEPT}


def test_an_error_held_as_a_value_is_found() -> None:
    # As a cell typed #N/A is kept, a flag's record saying it holds an error:
    # A4's true made one
    flag = struct.pack("<2H3H2B", BOOLERR, 8, 3, 0, GENERAL_XF, 1, 0)
    data = xls(sheets=SHEETS)
    assert data.count(flag) == 1
    error = flag[:-2] + struct.pack("<2B", ERROR_CODES["#N/A"], 1)

    assert _found(data=data.replace(flag, error)) == ["A2", "C3", "A4", "B4"]


def test_a_sheet_with_neither_has_none() -> None:
    data = xls(sheets=[Sheet(name=SHEET, cells={"A1": "Rate", "A2": 1.5, "B2": True})])

    assert _found(data=data) == []


@pytest.mark.parametrize(
    ("kept", "written"),
    [(DAY, days_since_epoch(value=DAY)), (7.25, 7.25)],
    ids=["a date", "a number"],
)
def test_a_date_or_a_number_of_nan_is_found(kept: date | float, written: float) -> None:
    # Which fastexcel reads as the date 1899-12-30 where it is styled as one,
    # its number given as NaN, as a crafted file may hold it
    data = xls(sheets=[Sheet(name=SHEET, cells={"A1": "Day", "B3": kept, "C3": 1.5})])
    number = struct.pack("<d", written)
    assert data.count(number) == 1

    found = xls_unread(
        data=data.replace(number, struct.pack("<d", math.nan)), sheet=SHEET
    ).unread

    assert [each.reference for each in found] == ["B3"]
    assert found[0].holds == NAN


def test_a_sheet_the_file_does_not_have_fails_the_build() -> None:
    with pytest.raises(CleanError) as raised:
        xls_unread(data=xls(sheets=SHEETS), sheet="Table 2")

    assert "the cells of XLS sheet Table 2 do not read" in str(raised.value)


def test_a_number_its_format_shows_as_a_cap_is_read_as_the_cap() -> None:
    # Row by row, and no other number, as 12.5 under the same format, 7 under
    # one with a + of an exponent's, or a text
    cells = {
        "A1": "Median",
        "A2": Formatted(value=12.5, format=CAPPED),
        "B3": Formatted(value=104, format=CAPPED),
        "A3": Formatted(value=7, format="0.00E+00"),
        "A4": Formatted(value=104, format=CAPPED),
    }

    found = xls_unread(data=xls(sheets=[Sheet(name=SHEET, cells=cells)]), sheet=SHEET)

    assert found.unread == ()
    assert [(each.cell.reference(), each.text) for each in found.shown] == [
        ("B3", "104+"),
        ("A4", "104+"),
    ]


def test_a_style_number_xlrd_cannot_keep_fails_the_build(tmp_path: Path) -> None:
    # A text's style of 0x8000, which xlrd reads the file without but
    # overflows keeping, as it keeps each cell's style to read its format, so
    # the build fails, not the run
    data = xls(sheets=[Sheet(name=SHEET, cells={"A1": "Median", "A2": 3.5})])
    text = struct.pack("<2H3HI", LABELSST, 10, 0, 0, GENERAL_XF, 0)
    assert data.count(text) == 1
    path = tmp_path / "book.xls"
    path.write_bytes(
        data.replace(text, struct.pack("<2H3HI", LABELSST, 10, 0, 0, 0x8000, 0))
    )

    with pytest.raises(CleanError) as raised:
        read_sheet(path=path, sheet=SHEET)

    assert f"the cells of XLS sheet {SHEET} do not read: OverflowError(" in str(
        raised.value
    )


def test_a_number_its_format_shows_as_a_cap_not_its_own_fails_the_build() -> None:
    # Among the other cells found, row by row
    cells = {"A1": Error(text="#N/A"), "B2": Formatted(value=110, format=CAPPED)}

    found = xls_unread(data=xls(sheets=[Sheet(name=SHEET, cells=cells)]), sheet=SHEET)

    assert [each.reference for each in found.unread] == ["A1", "B2"]
    assert "which shows it as 104+, a cap that is not its own" in found.unread[1].holds
    assert found.shown == ()


def test_a_number_of_nan_under_a_format_that_shows_a_cap_is_found_once() -> None:
    # As NaN, which no cap reads
    data = xls(
        sheets=[Sheet(name=SHEET, cells={"A2": Formatted(value=5.5, format=CAPPED)})]
    )
    number = struct.pack("<d", 5.5)
    assert data.count(number) == 1

    found = xls_unread(
        data=data.replace(number, struct.pack("<d", math.nan)), sheet=SHEET
    )

    assert [(each.reference, each.holds) for each in found.unread] == [("A2", NAN)]
    assert found.shown == ()

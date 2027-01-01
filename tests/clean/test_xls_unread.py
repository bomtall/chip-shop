import struct

import pytest

from fryer.clean.error import CleanError
from fryer.clean.xls_unread import xls_unread
from tests.core.workbooks import (
    BOOLERR,
    ERROR_CODES,
    GENERAL_XF,
    Error,
    Formula,
    Sheet,
    xls,
)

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


def test_an_error_or_a_formula_kept_as_no_text_is_found() -> None:
    # In the sheet read alone, not the cover's, row by row
    assert xls_unread(data=xls(sheets=SHEETS), sheet=SHEET) == ["A2", "C3", "B4"]


def test_an_error_held_as_a_value_is_found() -> None:
    # As a cell typed #N/A is kept, a flag's record saying it holds an error:
    # A4's true made one
    flag = struct.pack("<2H3H2B", BOOLERR, 8, 3, 0, GENERAL_XF, 1, 0)
    data = xls(sheets=SHEETS)
    assert data.count(flag) == 1
    error = flag[:-2] + struct.pack("<2B", ERROR_CODES["#N/A"], 1)

    found = xls_unread(data=data.replace(flag, error), sheet=SHEET)

    assert found == ["A2", "C3", "A4", "B4"]


def test_a_sheet_with_neither_has_none() -> None:
    data = xls(sheets=[Sheet(name=SHEET, cells={"A1": "Rate", "A2": 1.5, "B2": True})])

    assert xls_unread(data=data, sheet=SHEET) == []


def test_a_sheet_the_file_does_not_have_fails_the_build() -> None:
    with pytest.raises(CleanError) as raised:
        xls_unread(data=xls(sheets=SHEETS), sheet="Table 2")

    assert "the cells of XLS sheet Table 2 do not read" in str(raised.value)

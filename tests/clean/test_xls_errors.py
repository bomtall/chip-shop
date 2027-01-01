import struct

import pytest

from fryer.clean.error import CleanError
from fryer.clean.xls_errors import xls_errors
from fryer.core.workbook import open_workbook
from tests.core.workbooks import (
    BOOLERR,
    ERROR_CODES,
    GENERAL_XF,
    SECTOR,
    Error,
    Formula,
    Sheet,
    xls,
)

SHEET = "Table 1"
SHEETS = [
    Sheet(name="Cover", cells={"A1": Error(text="#REF!")}),
    Sheet(
        name=SHEET,
        cells={
            "A1": "Rate",
            "B1": 2.5,
            "A2": Error(text="#N/A"),
            "B2": Formula(formula="B1*2", value=5.0),
            "C3": Error(text="#DIV/0!"),
            "A4": True,
        },
    ),
]


def test_an_error_a_formula_gives_is_found() -> None:
    # In the sheet read alone, not the cover's
    assert xls_errors(data=xls(sheets=SHEETS), sheet=SHEET) == ["A2", "C3"]


def test_an_error_held_as_a_value_is_found() -> None:
    # As a cell typed #N/A is kept, a flag's record saying it holds an error:
    # A4's true made one
    flag = struct.pack("<2H3H2B", BOOLERR, 8, 3, 0, GENERAL_XF, 1, 0)
    data = xls(sheets=SHEETS)
    assert data.count(flag) == 1
    error = flag[:-2] + struct.pack("<2B", ERROR_CODES["#N/A"], 1)

    found = xls_errors(data=data.replace(flag, error), sheet=SHEET)

    assert found == ["A2", "C3", "A4"]


def test_a_sheet_without_one_has_none() -> None:
    data = xls(sheets=[Sheet(name=SHEET, cells={"A1": "Rate", "A2": 1.5, "B2": True})])

    assert xls_errors(data=data, sheet=SHEET) == []


def test_a_sheet_the_file_does_not_have_fails_the_build() -> None:
    with pytest.raises(CleanError) as raised:
        xls_errors(data=xls(sheets=SHEETS), sheet="Table 2")

    assert "the cells of XLS sheet Table 2 do not read" in str(raised.value)


def test_a_file_whose_sectors_chain_back_fails_the_build() -> None:
    # Its stream's last sector chained to its first, sector 2, after the one
    # of its table of sectors and the directory's: fastexcel reads it, and
    # xlrd refuses it as corrupt
    data = bytearray(xls(sheets=SHEETS))
    last = len(data) // SECTOR - 2
    struct.pack_into("<I", data, SECTOR + 4 * last, 2)
    corrupt = bytes(data)
    open_workbook(data=corrupt)

    with pytest.raises(CleanError) as raised:
        xls_errors(data=corrupt, sheet=SHEET)

    assert f"the cells of XLS sheet {SHEET} do not read" in str(raised.value)
    assert "Workbook corruption" in str(raised.value)

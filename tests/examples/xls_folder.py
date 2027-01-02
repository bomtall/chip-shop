import csv
import tomllib
from typing import TYPE_CHECKING

from fryer.core.sheet_layout import column_letters
from tests.core.workbooks import Sheet, xls

if TYPE_CHECKING:
    from pathlib import Path

# A fixture of an XLS workbook, which is binary, so none is committed: a
# folder of its sheets, each its cells in a CSV file of its name, which can
# be read and reviewed, and this file, which names the sheets in the
# workbook's order and the cells each merges, as A1:D1, written as Excel 97
# to 2003 write a workbook as it is served
SHEETS = "sheets.toml"
# What a number is written with in a sheet's file: digits, one point at most
# among them, and a minus sign before them at most
POINT, MINUS = ".", "-"


def is_xls_folder(*, folder: Path) -> bool:
    return (folder / SHEETS).is_file()


def xls_folder(*, folder: Path, to: Path) -> Path:
    # Each sheet's cells from its file, a field that is a number a number's
    # cell, any other that holds anything a text's, and an empty one no cell
    listed = tomllib.loads((folder / SHEETS).read_text(encoding="utf-8"))
    sheets = [
        Sheet(
            name=each["name"],
            cells=_cells(path=folder / f"{each['name']}.csv"),
            merged=tuple(each.get("merged", ())),
        )
        for each in listed["sheets"]
    ]
    to.write_bytes(xls(sheets=sheets))
    return to


def _cells(*, path: Path) -> dict[str, str | float]:
    with path.open(encoding="utf-8", newline="") as file:
        rows = list(csv.reader(file))
    return {
        f"{column_letters(column=column)}{row}": (
            float(text) if _is_number(text=text) else text
        )
        for row, fields in enumerate(rows, 1)
        for column, text in enumerate(fields, 1)
        if text
    }


def _is_number(*, text: str) -> bool:
    whole, point, fraction = text.removeprefix(MINUS).partition(POINT)
    parts = (whole, fraction) if point else (whole,)
    return all(part.isascii() and part.isdigit() for part in parts)

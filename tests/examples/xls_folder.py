import csv
import tomllib
from typing import TYPE_CHECKING

from pydantic import Field

from fryer.core.frozen import FrozenModel
from tests.core.workbooks import Sheet, cells_of, xls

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


class _Listed(FrozenModel):
    # A sheet, by its name, and the cells it merges, each as A1:D1
    name: str = Field(min_length=1)
    merged: tuple[str, ...]


class _Sheets(FrozenModel):
    # The workbook's sheets in its order, so a key misspelt is refused, not
    # passed over and the workbook written without it
    sheets: tuple[_Listed, ...] = Field(min_length=1)


def is_xls_folder(*, folder: Path) -> bool:
    return (folder / SHEETS).is_file()


def xls_folder(*, folder: Path, to: Path) -> Path:
    # Each sheet's cells from its file, a field that is a number a number's
    # cell, any other that holds anything a text's, and an empty one no cell
    listed = _Sheets.model_validate(
        tomllib.loads((folder / SHEETS).read_text(encoding="utf-8"))
    )
    sheets = [
        Sheet(
            name=each.name,
            cells=cells_of(rows=_rows(path=folder / f"{each.name}.csv")),
            merged=each.merged,
        )
        for each in listed.sheets
    ]
    to.write_bytes(xls(sheets=sheets))
    return to


def _rows(*, path: Path) -> list[list[str | float | None]]:
    with path.open(encoding="utf-8", newline="") as file:
        return [[_value(text=text) for text in fields] for fields in csv.reader(file)]


def _value(*, text: str) -> str | float | None:
    if not text:
        return None
    return float(text) if _is_number(text=text) else text


def _is_number(*, text: str) -> bool:
    whole, point, fraction = text.removeprefix(MINUS).partition(POINT)
    parts = (whole, fraction) if point else (whole,)
    return all(part.isascii() and part.isdigit() for part in parts)

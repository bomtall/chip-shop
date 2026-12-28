from typing import TYPE_CHECKING

import pytest

from fryer.clean.error import CleanError
from fryer.clean.sheet_table import read_sheet_table
from fryer.core.sheet_layout import SheetLayout, cell_at
from fryer.core.workbook import WorkbookFormat
from tests.clean.visits import (
    ABOVE,
    CELLS,
    COVER,
    HEADER,
    HEADING,
    ROWS,
    SHEET,
    TABLE,
    visits,
)
from tests.core.workbooks import Error, Sheet, Value, workbook

if TYPE_CHECKING:
    from pathlib import Path

FORMATS = list(WorkbookFormat)
NO_MERGES = ()
# A second table, as one sheet may hold beside the first, past a blank column
BESIDE: dict[str, Value] = {
    "F4": "Region",
    "G4": "Visits",
    "F5": "Fixture region",
    "G5": 2500,
}


def _read(
    *,
    tmp_path: Path,
    form: WorkbookFormat,
    cells: dict[str, Value],
    header: str,
    merged: tuple[str, ...],
) -> dict[str, list[str | None]]:
    path = tmp_path / f"book.{form}"
    path.write_bytes(visits(form=form, cells=cells, merged=merged))
    layout = SheetLayout(sheet=SHEET, header=cell_at(reference=header))
    return read_sheet_table(path=path, layout=layout).collect().to_dict(as_series=False)


def _refused(
    *,
    tmp_path: Path,
    form: WorkbookFormat,
    cells: dict[str, Value],
    header: str,
    merged: tuple[str, ...],
) -> str:
    with pytest.raises(CleanError) as raised:
        _read(tmp_path=tmp_path, form=form, cells=cells, header=header, merged=merged)
    return str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_a_table_is_read_by_its_header_from_the_cell_declared(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Each header cell names its column as one line, read as text
    assert (
        _read(
            tmp_path=tmp_path, form=form, cells=CELLS, header=HEADER, merged=NO_MERGES
        )
        == TABLE
    )


@pytest.mark.parametrize("form", FORMATS)
def test_notes_below_a_blank_row_and_a_table_beside_are_not_read(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    cells = {**CELLS, **BESIDE, "A9": "Source: synthetic notes"}

    assert (
        _read(
            tmp_path=tmp_path, form=form, cells=cells, header=HEADER, merged=NO_MERGES
        )
        == TABLE
    )
    assert _read(
        tmp_path=tmp_path, form=form, cells=cells, header="F4", merged=NO_MERGES
    ) == {"Region": ["Fixture region"], "Visits": ["2500"]}


@pytest.mark.parametrize("form", FORMATS)
def test_a_table_below_another_is_read_from_its_own_header(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    below = {"A10": "Table 1b", "A11": "Year", "B11": 2023, "A12": 2024, "B12": 7.5}

    # Its header may hold numbers, each named by its text
    assert _read(
        tmp_path=tmp_path,
        form=form,
        cells={**CELLS, **below},
        header="A11",
        merged=NO_MERGES,
    ) == {"Year": ["2024"], "2023": ["7.5"]}


@pytest.mark.parametrize("form", FORMATS)
def test_a_header_cell_that_is_blank_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    message = _refused(
        tmp_path=tmp_path, form=form, cells=CELLS, header="A20", merged=NO_MERGES
    )

    assert "the table's header starts at A20, which is blank" in message


@pytest.mark.parametrize("form", FORMATS)
def test_a_sheet_the_workbook_does_not_have_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    path = tmp_path / f"book.{form}"
    path.write_bytes(
        workbook(form=form, sheets=[COVER, Sheet(name="Table 1", cells=CELLS)])
    )
    layout = SheetLayout(sheet=SHEET, header=cell_at(reference=HEADER))

    with pytest.raises(CleanError) as raised:
        read_sheet_table(path=path, layout=layout)

    assert "the workbook has no sheet Table_1, only Cover, Table 1" in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    "merged",
    [pytest.param(NO_MERGES, id="blank"), pytest.param(("D4:E4",), id="merged")],
)
def test_values_below_a_blank_header_cell_fail_the_build(
    tmp_path: Path, form: WorkbookFormat, merged: tuple[str, ...]
) -> None:
    # A column with no name, or a header cell merged across two, which names
    # only the first of them
    cells = {**CELLS, "E6": "a value"}

    message = _refused(
        tmp_path=tmp_path, form=form, cells=cells, header=HEADER, merged=merged
    )

    assert "column E holds values in the table's rows, below E4" in message


@pytest.mark.parametrize("form", FORMATS)
def test_two_columns_of_one_name_fail_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Named alike once spaces are made one
    cells = {**CELLS, "E4": "Share of\ntotal"}

    message = _refused(
        tmp_path=tmp_path, form=form, cells=cells, header=HEADER, merged=NO_MERGES
    )

    assert "the table's header names more than one column Share of total" in message


@pytest.mark.parametrize("form", FORMATS)
def test_a_header_with_no_rows_below_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    cells = {**ABOVE, **HEADING, "A6": "Source: synthetic notes"}

    message = _refused(
        tmp_path=tmp_path, form=form, cells=cells, header=HEADER, merged=NO_MERGES
    )

    assert "the table headed at A4 has no rows" in message


def test_an_xlsx_cell_holding_an_error_fails_the_build(tmp_path: Path) -> None:
    # fastexcel reads it as empty, so it is found in the sheet's XML, even
    # below the table
    cells = {**CELLS, "D7": Error(text="#N/A"), "D9": Error(text="#REF!")}

    message = _refused(
        tmp_path=tmp_path,
        form=WorkbookFormat.XLSX,
        cells=cells,
        header=HEADER,
        merged=NO_MERGES,
    )

    assert (
        "2 cells of sheet Table_1, the first D7, hold an error or a formula whose"
        " value the file does not keep"
    ) in message


def test_an_ods_cell_holding_an_error_fails_the_build(tmp_path: Path) -> None:
    cells = {**HEADING, **ROWS, "D7": Error(text="#N/A")}

    message = _refused(
        tmp_path=tmp_path,
        form=WorkbookFormat.ODS,
        cells=cells,
        header=HEADER,
        merged=NO_MERGES,
    )

    assert "D7 holds the error #N/A" in message


def test_a_file_that_is_no_workbook_fails_the_build(tmp_path: Path) -> None:
    path = tmp_path / "book.xlsx"
    path.write_bytes(b"<!doctype html><p>Not found</p>")
    layout = SheetLayout(sheet=SHEET, header=cell_at(reference=HEADER))

    with pytest.raises(CleanError) as raised:
        read_sheet_table(path=path, layout=layout)

    assert "not an XLSX or ODS workbook, as not a zip" in str(raised.value)

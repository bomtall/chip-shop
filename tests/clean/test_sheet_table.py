import math
import struct
from datetime import date
from typing import TYPE_CHECKING

import pytest

from fryer.clean.error import CleanError
from fryer.clean.sheet_table import read_table_past_blanks
from fryer.core.header_blanks import HeaderBlanks, UnheadedColumn
from fryer.core.sheet_layout import Cell, SheetLayout, cell_at
from fryer.core.workbook import ODS_CONTENT, WorkbookFormat
from tests.clean.sheet_tables import read_sheet_table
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
from tests.core.workbooks import (
    DATE_STYLE,
    FORMATS,
    Crafted,
    Duration,
    Error,
    Formatted,
    Formula,
    Sheet,
    Value,
    changed,
    days_since_epoch,
    workbook,
)

if TYPE_CHECKING:
    from pathlib import Path

    import polars as pl

NO_MERGES = ()
# A second table, as one sheet may hold beside the first, past a blank column
BESIDE: dict[str, Value] = {
    "F4": "Region",
    "G4": "Visits",
    "F5": "Fixture region",
    "G5": 2500,
}
# A row of every site's total, below the header, which a blank row parts from
# the table's rows, from row 7
TOTALS: dict[str, Value] = {"A5": "All sites", "C5": 2500}
FIRST_ROW = 7


def _below(*, header: str) -> SheetLayout:
    # The table's rows right below its header, as a source names no first row
    cell = cell_at(reference=header)
    return SheetLayout(
        sheet=SHEET,
        title=None,
        header=cell,
        units_row=False,
        first_row=cell.row + 1,
        footer=None,
    )


def _down(*, cells: dict[str, Value], rows: int) -> dict[str, Value]:
    # The cells as far down the sheet as so many rows more
    moved = {reference: cell_at(reference=reference) for reference in cells}
    return {
        Cell(row=cell.row + rows, column=cell.column).reference(): cells[reference]
        for reference, cell in moved.items()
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
    layout = _below(header=header)
    return read_sheet_table(path=path, layout=layout).collect().to_dict(as_series=False)


def _parted(
    *, tmp_path: Path, form: WorkbookFormat, cells: dict[str, Value]
) -> pl.LazyFrame:
    # Read from row 7, below the totals and the blank row that parts them
    path = tmp_path / f"book.{form}"
    path.write_bytes(visits(form=form, cells=cells, merged=NO_MERGES))
    layout = SheetLayout(
        sheet=SHEET,
        title=None,
        header=cell_at(reference=HEADER),
        units_row=False,
        first_row=FIRST_ROW,
        footer=None,
    )
    return read_sheet_table(path=path, layout=layout)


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

    with pytest.raises(CleanError) as raised:
        read_sheet_table(path=path, layout=_below(header=HEADER))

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


# How the sheet's title reads, as a source of a sheet named by its number
# says, and the source line a release writes right below the rows
TITLE = "Table 1: Synthetic visits by site"
FOOTER = "Source: synthetic"
SOURCE_LINE: dict[str, Value] = {"A8": "Source: synthetic notes"}


def _laid_out(
    *,
    tmp_path: Path,
    form: WorkbookFormat,
    cells: dict[str, Value],
    title: str | None,
    footer: str | None,
) -> pl.LazyFrame:
    path = tmp_path / f"book.{form}"
    path.write_bytes(visits(form=form, cells=cells, merged=NO_MERGES))
    cell = cell_at(reference=HEADER)
    layout = SheetLayout(
        sheet=SHEET,
        title=title,
        header=cell,
        units_row=False,
        first_row=cell.row + 1,
        footer=footer,
    )
    return read_sheet_table(path=path, layout=layout)


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    "title",
    [
        pytest.param(TITLE, id="its start"),
        pytest.param(f"{ABOVE['A1']}", id="the whole of it"),
        pytest.param("Table 1: Synthetic visits by ... and month", id="a gap"),
        pytest.param("Table 1: ... visits ... month", id="two gaps"),
    ],
)
def test_a_sheet_whose_title_reads_as_its_layout_says_is_read(
    tmp_path: Path, form: WorkbookFormat, title: str
) -> None:
    # Its start first, then each part after a gap, which stands for text a
    # release writes anew, as the years its figures cover
    read = _laid_out(
        tmp_path=tmp_path, form=form, cells=CELLS, title=title, footer=None
    )

    assert read.collect().to_dict(as_series=False) == TABLE


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    "title",
    [
        pytest.param("Synthetic visits", id="not its start"),
        pytest.param("Table 1: ... by region", id="a part it does not hold"),
        pytest.param("Table 1: ... month ... by site", id="parts out of order"),
    ],
)
def test_a_title_that_does_not_read_as_its_layout_says_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, title: str
) -> None:
    with pytest.raises(CleanError) as raised:
        _laid_out(tmp_path=tmp_path, form=form, cells=CELLS, title=title, footer=None)

    assert f"where its title reads {title}: another table" in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    ("title", "shown"),
    [
        pytest.param(
            "Table 1: Synthetic visits by region and month",
            "Table 1: Synthetic visits by region and month",
            id="another table",
        ),
        pytest.param(None, "nothing", id="no title"),
    ],
)
def test_a_sheet_titled_otherwise_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, title: str | None, shown: str
) -> None:
    # As a release that numbers its sheets otherwise puts another table of
    # the same header on the sheet, which would be read as this one
    cells = {
        reference: value for reference, value in CELLS.items() if reference != "A1"
    }
    if title is not None:
        cells["A1"] = title

    with pytest.raises(CleanError) as raised:
        _laid_out(tmp_path=tmp_path, form=form, cells=cells, title=TITLE, footer=None)

    assert (
        f"sheet Table_1 is titled {shown}, in A1, where its title reads {TITLE}:"
        " another table"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_the_rows_end_at_a_footer_right_below_them(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # The source line, with no blank row between, is not read as a row
    read = _laid_out(
        tmp_path=tmp_path,
        form=form,
        cells={**CELLS, **SOURCE_LINE},
        title=None,
        footer=FOOTER,
    )

    assert read.collect().to_dict(as_series=False) == TABLE


@pytest.mark.parametrize("form", FORMATS)
def test_a_footer_below_a_blank_row_ends_the_rows_as_the_blank_row_does(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # So a release that parts the line from the rows reads as before
    read = _laid_out(
        tmp_path=tmp_path,
        form=form,
        cells={**CELLS, **_down(cells=SOURCE_LINE, rows=1)},
        title=None,
        footer=FOOTER,
    )

    assert read.collect().to_dict(as_series=False) == TABLE


@pytest.mark.parametrize("form", FORMATS)
def test_a_line_right_below_the_rows_is_a_row_where_no_footer_is_given(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As every table was read before a footer could be given
    read = _laid_out(
        tmp_path=tmp_path,
        form=form,
        cells={**CELLS, **SOURCE_LINE},
        title=None,
        footer=None,
    )

    assert read.collect().row(-1) == ("Source: synthetic notes", None, None, None)


@pytest.mark.parametrize("form", FORMATS)
def test_a_row_of_values_whose_first_cell_starts_as_the_footer_is_a_row(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # A footer is a line alone, blank in the table's other columns, so one that
    # a row's first cell starts with does not end the table there
    cells = {**CELLS, "A6": "Source: synthetic gallery", "C6": 950}

    read = _laid_out(
        tmp_path=tmp_path,
        form=form,
        cells={**cells, **SOURCE_LINE},
        title=None,
        footer=FOOTER,
    )

    assert read.collect()["Site"].to_list() == [
        "Fixtureland Museum",
        "Source: synthetic gallery",
        "Fixtureland Museum",
    ]


@pytest.mark.parametrize("form", FORMATS)
def test_the_rows_end_at_a_footer_in_the_tables_last_column_right_below_them(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As the ONS's workforce jobs write their enquiries line, a line alone in
    # whichever column
    read = _laid_out(
        tmp_path=tmp_path,
        form=form,
        cells={**CELLS, "D8": SOURCE_LINE["A8"]},
        title=None,
        footer=FOOTER,
    )

    assert read.collect().to_dict(as_series=False) == TABLE


# The table with its column of sites unheaded, read by the name the layout
# gives it, and a column blank throughout between the sites and the months,
# as the ONS's workforce jobs lay out theirs, and the table as the reader
# gives it
SITES = UnheadedColumn(column=1, name="site")
GAP = 2
GAPPED_TABLE = {"site": TABLE["Site"]} | {
    name: column for name, column in TABLE.items() if name != "Site"
}


def _gapped(*, cells: dict[str, Value]) -> dict[str, Value]:
    # Every cell of the table but the sites' one column on, and the sites'
    # header cell blank
    moved: dict[str, Value] = {}
    for reference, value in cells.items():
        cell = cell_at(reference=reference)
        on = cell.row >= cell_at(reference=HEADER).row and cell.column > 1
        moved[Cell(row=cell.row, column=cell.column + on).reference()] = value
    del moved[HEADER]
    return moved


def _read_gapped(
    *,
    tmp_path: Path,
    form: WorkbookFormat,
    cells: dict[str, Value],
    blank_columns: tuple[int, ...],
) -> pl.LazyFrame:
    path = tmp_path / f"book.{form}"
    path.write_bytes(visits(form=form, cells=cells, merged=NO_MERGES))
    cell = cell_at(reference=HEADER)
    layout = SheetLayout(
        sheet=SHEET,
        title=None,
        header=cell,
        units_row=False,
        first_row=cell.row + 1,
        footer=None,
    )
    blanks = HeaderBlanks(unheaded=(SITES,), blank_columns=blank_columns)
    return read_table_past_blanks(path=path, layout=layout, blanks=blanks)


@pytest.mark.parametrize("form", FORMATS)
def test_a_header_runs_over_the_blank_cells_its_layout_names(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # A column whose header cell is blank read by the name given, and one
    # blank throughout passed over, so the columns beyond are read too
    read = _read_gapped(
        tmp_path=tmp_path, form=form, cells=_gapped(cells=CELLS), blank_columns=(GAP,)
    )

    assert read.collect().to_dict(as_series=False) == GAPPED_TABLE


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    ("cell", "column"),
    [
        pytest.param("A4", "the sites'", id="unheaded"),
        pytest.param("B4", "the blank", id="blank"),
    ],
)
def test_a_blank_header_cell_a_release_heads_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, cell: str, column: str
) -> None:
    # Rather than read the column by a name the sheet does not give it, or
    # pass over a column the release has headed
    cells = {**_gapped(cells=CELLS), cell: f"Synthetic {column} column"}

    with pytest.raises(CleanError) as raised:
        _read_gapped(tmp_path=tmp_path, form=form, cells=cells, blank_columns=(GAP,))

    assert (
        f"{cell} is headed Synthetic {column} column, where the source says the"
        " table's header cell there is blank: a column a release heads"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    "cell",
    [
        pytest.param("B6", id="in the table's rows"),
        pytest.param("B5", id="in its first row"),
        pytest.param("B7", id="in its last row"),
    ],
)
def test_a_value_in_a_blank_column_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, cell: str
) -> None:
    # Rather than being passed over unseen
    cells = {**_gapped(cells=CELLS), cell: 950}

    with pytest.raises(CleanError) as raised:
        _read_gapped(tmp_path=tmp_path, form=form, cells=cells, blank_columns=(GAP,))

    assert (
        f"{cell} holds 950, where the source says column B is blank throughout: a"
        " column a release fills"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_a_header_that_ends_before_a_blank_cell_its_layout_names_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As one a release cuts short would, so no column the layout names is
    # left unread
    with pytest.raises(CleanError) as raised:
        _read_gapped(
            tmp_path=tmp_path,
            form=form,
            cells=_gapped(cells=CELLS),
            blank_columns=(GAP, 7),
        )

    assert (
        "the table's header ends before column G, whose header cell the source"
        " says is blank: a header a release cuts short"
    ) in str(raised.value)


# A row of units under the header, as the ONS writes one, a unit a column but
# the share's, whose cell is left blank, and the table as the reader gives it,
# each unit before any notes its header cell gives
UNITS: dict[str, Value] = {"A5": "(name)", "B5": "(month)", "C5": "(number)"}
UNITS_TABLE = {
    "Site (name)": TABLE["Site"],
    "Month (month)": TABLE["Month"],
    "Visits (number) [note 1]": TABLE["Visits [note 1]"],
    "Share of total": TABLE["Share of total"],
}


def _units(
    *, tmp_path: Path, form: WorkbookFormat, cells: dict[str, Value], first_row: int
) -> pl.LazyFrame:
    # Headed in row 4 over its units in row 5
    path = tmp_path / f"book.{form}"
    path.write_bytes(visits(form=form, cells=cells, merged=NO_MERGES))
    layout = SheetLayout(
        sheet=SHEET,
        title=None,
        header=cell_at(reference=HEADER),
        units_row=True,
        first_row=first_row,
        footer=None,
    )
    return read_sheet_table(path=path, layout=layout)


@pytest.mark.parametrize("form", FORMATS)
def test_a_column_is_named_by_its_header_and_the_unit_below_it(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Each as one line, the unit as if on a line of its own, before the notes
    # of a header cell that gives them, as a period's header cell writes a
    # unit and notes, and the rows read from below the units, a column whose
    # unit is blank named by its header
    cells = {**ABOVE, **HEADING, **UNITS, **_down(cells=ROWS, rows=1)}

    read = _units(tmp_path=tmp_path, form=form, cells=cells, first_row=6)

    assert read.collect().to_dict(as_series=False) == UNITS_TABLE


@pytest.mark.parametrize("form", FORMATS)
def test_the_rows_below_units_totals_and_a_blank_row_are_read_from_the_first_row(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # The totals and the blank row counted from below the units
    totals = _down(cells=TOTALS, rows=1)
    cells = {**ABOVE, **HEADING, **UNITS, **totals, **_down(cells=ROWS, rows=3)}

    read = _units(tmp_path=tmp_path, form=form, cells=cells, first_row=FIRST_ROW + 1)

    assert read.collect().to_dict(as_series=False) == UNITS_TABLE


@pytest.mark.parametrize("form", FORMATS)
def test_a_row_of_units_dropped_above_the_totals_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # The totals read as units, and the blank row where a total is
    cells = {**ABOVE, **HEADING, **TOTALS, **_down(cells=ROWS, rows=3)}

    with pytest.raises(CleanError) as raised:
        _units(tmp_path=tmp_path, form=form, cells=cells, first_row=FIRST_ROW + 1)

    assert (
        "row 6 is blank, where a row of the totals of the table headed at A4 is,"
        " above its rows from row 8"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_the_rows_below_totals_and_a_blank_row_are_read_from_the_first_row(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    cells = {**ABOVE, **HEADING, **TOTALS, **_down(cells=ROWS, rows=2)}

    read = _parted(tmp_path=tmp_path, form=form, cells=cells)

    assert read.collect().to_dict(as_series=False) == TABLE


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    "cells",
    [
        pytest.param(
            {**ABOVE, **HEADING, **TOTALS, **_down(cells=ROWS, rows=1)},
            id="the blank row gone",
        ),
        pytest.param(
            {
                **ABOVE,
                **HEADING,
                **TOTALS,
                "A6": "All galleries",
                "C6": 900,
                **_down(cells=ROWS, rows=3),
            },
            id="a row of totals added",
        ),
        pytest.param(
            {**ABOVE, **HEADING, **_down(cells=ROWS, rows=1)},
            id="the totals dropped",
        ),
    ],
)
def test_a_row_added_or_dropped_above_the_rows_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, cells: dict[str, Value]
) -> None:
    # Rather than read a total as a row, or pass a row over
    with pytest.raises(CleanError) as raised:
        _parted(tmp_path=tmp_path, form=form, cells=cells)

    assert (
        "row 6 holds values, where a blank row parts the totals of the table headed"
        " at A4 from its rows, from row 7"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_a_blank_row_where_a_total_is_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # The totals left out, the rows where they were declared to start
    cells = {**ABOVE, **HEADING, **_down(cells=ROWS, rows=2)}

    with pytest.raises(CleanError) as raised:
        _parted(tmp_path=tmp_path, form=form, cells=cells)

    assert (
        "row 5 is blank, where a row of the totals of the table headed at A4 is,"
        " above its rows from row 7"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_a_table_of_its_totals_alone_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # The sheet ends with the totals, above the row its rows would start in
    with pytest.raises(CleanError) as raised:
        _parted(tmp_path=tmp_path, form=form, cells={**ABOVE, **HEADING, **TOTALS})

    assert "the table headed at A4 has no rows" in str(raised.value)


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
        "2 cells of sheet Table_1 are not read as the file means them: the first,"
        " D7, holds an error or a formula whose value the file does not keep, which"
        " fastexcel reads as empty"
    ) in message


def test_an_xls_cell_holding_an_error_or_no_text_fails_the_build(
    tmp_path: Path,
) -> None:
    # fastexcel reads each as empty, so an error is found by its cell type and
    # a formula whose value is kept as no text by its record, even below the
    # table
    cells = {
        **CELLS,
        "D7": Error(text="#N/A"),
        "B9": Formula(formula="C7*2", value=None),
        "D9": Error(text="#REF!"),
    }

    message = _refused(
        tmp_path=tmp_path,
        form=WorkbookFormat.XLS,
        cells=cells,
        header=HEADER,
        merged=NO_MERGES,
    )

    assert (
        "3 cells of sheet Table_1 are not read as the file means them: the first,"
        " D7, holds an error or a formula whose value the file keeps as no text,"
        " which fastexcel reads as empty"
    ) in message


@pytest.mark.parametrize(
    ("form", "cell", "holds"),
    [
        pytest.param(
            WorkbookFormat.XLSX,
            Crafted(attributes=f's="{DATE_STYLE}"', xml="<v>nan</v>"),
            "NaN, which is no number, and which fastexcel reads as the date"
            " 1899-12-30 where the cell is styled as a date",
            id="an xlsx date of nan",
        ),
        pytest.param(
            WorkbookFormat.XLSX,
            Crafted(attributes='t="s"', xml="<v>-1</v>"),
            "the index '-1' among the shared strings, which is no whole number,"
            " and which fastexcel reads as the first",
            id="an xlsx text of no shared string",
        ),
        pytest.param(
            WorkbookFormat.ODS,
            Duration(text="PT1H"),
            "a time of day or a duration, which is not read, however it is written",
            id="an ods time written in part",
        ),
        pytest.param(
            WorkbookFormat.ODS,
            Duration(text="PT08H34M00S"),
            "a time of day or a duration, which is not read, however it is written",
            id="an ods time written in full",
        ),
        pytest.param(
            WorkbookFormat.ODS,
            Crafted(
                attributes='office:value-type="boolean" office:boolean-value="1"',
                xml="<text:p>TRUE</text:p>",
            ),
            "a boolean written '1', not true or false, which fastexcel may read as"
            " false",
            id="an ods flag written 1",
        ),
        pytest.param(
            WorkbookFormat.ODS,
            Crafted(
                attributes=(
                    'office:value-type="float" office:value="5"'
                    ' table:number-columns-repeated="0"'
                ),
                xml="<text:p>5</text:p>",
            ),
            "a cell repeated '0' times, where ODS repeats one a whole number of"
            " times from 1, and fastexcel reads 0 times as none",
            id="an ods cell repeated 0 times",
        ),
    ],
)
def test_a_cell_fastexcel_reads_otherwise_than_its_file_means_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, cell: Value, holds: str
) -> None:
    # Found in the file apart, even below the table, where fastexcel reads
    # it as another value, or as empty, or as no cell at all
    message = _refused(
        tmp_path=tmp_path,
        form=form,
        cells={**CELLS, "D8": cell},
        header=HEADER,
        merged=NO_MERGES,
    )

    assert (
        f"1 cells of sheet {SHEET} are not read as the file means them: the first,"
        f" D8, holds {holds}"
    ) in message


# How NHS England's referral to treatment gives a median or a percentile wait
# past its last band in its XLSX files: the number 104 under a format that
# shows it as 104+, which its XLS files write as text
CAPPED = '[<104]0.0;[>=104]"104+"'


@pytest.mark.parametrize("form", [WorkbookFormat.XLSX, WorkbookFormat.XLS])
def test_a_number_its_format_shows_as_a_cap_reads_as_the_cap(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As an XLS file writing the cap as text reads, and a number under the
    # same format but under the cap as the number
    cells = {
        **CELLS,
        "D5": Formatted(value=104, format=CAPPED),
        "D7": Formatted(value=0.5, format=CAPPED),
    }
    written = {**CELLS, "D5": "104+", "D7": 0.5}

    read = _read(tmp_path=tmp_path, form=form, cells=cells, header=HEADER, merged=())

    assert read["Share of total"] == ["104+", "..", "0.5"]
    assert read == _read(
        tmp_path=tmp_path, form=form, cells=written, header=HEADER, merged=()
    )


@pytest.mark.parametrize("form", [WorkbookFormat.XLSX, WorkbookFormat.XLS])
def test_a_number_its_format_shows_as_another_cap_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Whose figure the file and its format give otherwise, even below the table
    cells = {**CELLS, "D9": Formatted(value=110, format=CAPPED)}

    message = _refused(
        tmp_path=tmp_path, form=form, cells=cells, header=HEADER, merged=NO_MERGES
    )

    assert (
        f"1 cells of sheet {SHEET} are not read as the file means them: the first,"
        f" D9, holds the number 110 under the format {CAPPED}, which shows it as"
        " 104+, a cap that is not its own, so it is read as neither"
    ) in message


def test_an_xls_date_of_nan_fails_the_build(tmp_path: Path) -> None:
    # Its number given as NaN, as a crafted file may hold it, which fastexcel
    # reads as the date 1899-12-30
    path = tmp_path / "book.xls"
    data = visits(form=WorkbookFormat.XLS, cells=CELLS, merged=NO_MERGES)
    day = struct.pack("<d", days_since_epoch(value=date(2024, 2, 1)))
    assert data.count(day) == 1
    path.write_bytes(data.replace(day, struct.pack("<d", math.nan)))

    with pytest.raises(CleanError) as raised:
        read_sheet_table(path=path, layout=_below(header=HEADER))

    assert (
        f"1 cells of sheet {SHEET} are not read as the file means them: the first,"
        " B7, holds NaN, which is no number"
    ) in str(raised.value)


def test_an_ods_row_repeated_0_times_fails_the_build(tmp_path: Path) -> None:
    # Which fastexcel reads as no row, the rows below it moving up into the
    # table
    path = tmp_path / "book.ods"
    row = (
        '<table:table-row><table:table-cell office:value-type="string">'
        "<text:p>Fixture-on-Sea Gallery</text:p>"
    )
    path.write_bytes(
        changed(
            data=visits(form=WorkbookFormat.ODS, cells=CELLS, merged=NO_MERGES),
            member=ODS_CONTENT,
            old=row,
            new=row.replace(
                "<table:table-row>",
                '<table:table-row table:number-rows-repeated="0">',
            ),
        )
    )

    with pytest.raises(CleanError) as raised:
        read_sheet_table(path=path, layout=_below(header=HEADER))

    assert (
        f"1 cells of sheet {SHEET} are not read as the file means them: the first,"
        " A6, holds the start of a row repeated '0' times"
    ) in str(raised.value)


def test_an_ods_cell_holding_an_error_fails_the_build(tmp_path: Path) -> None:
    cells = {**HEADING, **ROWS, "D7": Error(text="#N/A")}

    message = _refused(
        tmp_path=tmp_path,
        form=WorkbookFormat.ODS,
        cells=cells,
        header=HEADER,
        merged=NO_MERGES,
    )

    assert f"D7 of sheet {SHEET} holds the error #N/A" in message


def test_a_file_that_is_no_workbook_fails_the_build(tmp_path: Path) -> None:
    path = tmp_path / "book.xlsx"
    path.write_bytes(b"<!doctype html><p>Not found</p>")

    with pytest.raises(CleanError) as raised:
        read_sheet_table(path=path, layout=_below(header=HEADER))

    assert (
        "not an XLSX, ODS or XLS workbook, as neither a zip nor a compound file"
    ) in str(raised.value)

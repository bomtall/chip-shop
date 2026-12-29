import tomllib
from datetime import date
from typing import TYPE_CHECKING

import pytest

from fryer.clean.error import CleanError
from fryer.clean.sheet_periods import period_rows
from fryer.clean.sheet_table import read_sheet_table
from fryer.core.declaration import Declaration
from fryer.core.sheet_layout import SheetLayout
from tests.clean.homes import (
    CODES,
    COLUMNS,
    HEADER,
    NAMES,
    NOTES,
    ROWS,
    SHEET,
    YEARS,
    Column,
    homes,
)
from tests.core.declarations import WIDE_SPREADSHEET
from tests.core.workbooks import FORMATS

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from fryer.core.declaration import Table
    from fryer.core.workbook import WorkbookFormat


def _table(*, text: str) -> Table:
    table = Declaration.model_validate(tomllib.loads(text)).table
    assert table is not None
    return table


def _rows(
    *, tmp_path: Path, form: WorkbookFormat, columns: Sequence[Column], table: Table
) -> list[dict[str, str | None]]:
    path = tmp_path / f"book.{form}"
    path.write_bytes(homes(form=form, columns=columns))
    layout = SheetLayout(sheet=SHEET, header=HEADER, first_row=HEADER.row + 1)
    read = read_sheet_table(path=path, layout=layout)
    return period_rows(table=table, raw=read).collect().to_dicts()


@pytest.mark.parametrize("form", FORMATS)
def test_each_period_cell_is_a_row_of_its_id_columns_period_and_value(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # A year headed by a number or by text alike, a marker kept as text for
    # the cleaning to make null, no row for the empty cell, and the notes
    # after the years read as an id column, as the table declares them
    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=COLUMNS,
        table=_table(text=WIDE_SPREADSHEET),
    )

    assert rows == ROWS


@pytest.mark.parametrize("form", FORMATS)
def test_a_period_is_named_as_its_header_cell_reads(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As one line, as every header cell is, with any note in it
    headers: list[str | float | date] = [
        2015.0,
        "2016\n[r] [note 5]",
        "2024-25",
        "2024 Q1",
        date(2024, 1, 31),
    ]
    periods = [Column(header=header, cells=(1, 2, 3)) for header in headers]

    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=(CODES, NAMES, *periods, NOTES),
        table=_table(text=WIDE_SPREADSHEET),
    )

    assert list(dict.fromkeys(row["period"] for row in rows)) == [
        "2015",
        "2016 [r] [note 5]",
        "2024-25",
        "2024 Q1",
        "2024-01-31",
    ]


@pytest.mark.parametrize("form", FORMATS)
def test_an_id_column_is_found_by_any_of_its_names(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # So a release that renames one, declared, is read as before
    text = WIDE_SPREADSHEET.replace(
        'source_name = "Area name"\n',
        'source_name = "Area name"\nalso_named = ["Area"]\n',
    )
    renamed = Column(header="Area", cells=NAMES.cells)

    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=(CODES, renamed, *YEARS, NOTES),
        table=_table(text=text),
    )

    assert {row["period"] for row in rows} == {"2015", "2016", "2017"}
    assert {row["Area"] for row in rows} == set(NAMES.cells)


@pytest.mark.parametrize("form", FORMATS)
def test_a_header_of_id_columns_alone_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    with pytest.raises(CleanError) as raised:
        _rows(
            tmp_path=tmp_path,
            form=form,
            columns=(CODES, NAMES, NOTES),
            table=_table(text=WIDE_SPREADSHEET),
        )

    assert "the table's header has no period column" in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_two_period_columns_of_one_name_fail_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # One headed by a number and one by text, read alike, so neither's values
    # are taken for the period's
    again = Column(header=2017, cells=(1, 2, 3))

    with pytest.raises(CleanError) as raised:
        _rows(
            tmp_path=tmp_path,
            form=form,
            columns=(*COLUMNS, again),
            table=_table(text=WIDE_SPREADSHEET),
        )

    assert "the table's header names more than one column 2017" in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize("header", ["period", "value"])
def test_a_period_named_as_a_column_the_reader_adds_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, header: str
) -> None:
    # As a table already long would, declared as a table of periods
    named = Column(header=header, cells=(1, 2, 3))

    with pytest.raises(CleanError) as raised:
        _rows(
            tmp_path=tmp_path,
            form=form,
            columns=(CODES, NAMES, named, NOTES),
            table=_table(text=WIDE_SPREADSHEET),
        )

    assert (
        f"the table's header has a period {header}, a name the reader gives a column"
        " it adds"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_a_table_whose_period_cells_are_all_empty_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Its rows hold their ids alone, so it would build to no rows at all, as a
    # release whose values are left out would
    empty = tuple(
        Column(header=year.header, cells=(None,) * len(year.cells)) for year in YEARS
    )

    with pytest.raises(CleanError) as raised:
        _rows(
            tmp_path=tmp_path,
            form=form,
            columns=(CODES, NAMES, *empty, NOTES),
            table=_table(text=WIDE_SPREADSHEET),
        )

    assert "the table has no rows: every one of its period cells is empty" in str(
        raised.value
    )

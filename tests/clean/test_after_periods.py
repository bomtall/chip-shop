import tomllib
from typing import TYPE_CHECKING

import pytest

from fryer.clean.after_periods import after_periods
from fryer.clean.error import CleanError
from fryer.clean.sheet_periods import period_rows
from fryer.clean.sheet_table import read_sheet_table
from fryer.core.declaration import Declaration
from fryer.core.sheet_layout import SheetLayout, after_periods_of
from tests.clean.homes import (
    AFTER_YEARS,
    CHANGE,
    CODES,
    HEADER,
    NAMES,
    NOTES,
    PERCENTAGE,
    ROWS,
    SHEET,
    YEARS,
    Column,
    homes,
)
from tests.core.declarations import AFTER, AFTER_SPREADSHEET
from tests.core.workbooks import FORMATS

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from fryer.core.workbook import WorkbookFormat

DECLARED = Declaration.model_validate(tomllib.loads(AFTER_SPREADSHEET))
# A year a release adds, and the columns after it renamed for it
ADDED = Column(header=2018, cells=(1350, 660, 95))
MOVED_ON = (
    Column(header="Change 2017 to 2018", cells=CHANGE.cells),
    Column(header="Percentage change 2017 to 2018 (%)", cells=PERCENTAGE.cells),
)
# A column a release adds after the others, which starts as none of them
RANKED = Column(header="Rank in 2017", cells=(1, 2, 3))


def _starts() -> tuple[str, ...]:
    assert DECLARED.source is not None
    starts = after_periods_of(source=DECLARED.source)
    assert starts is not None
    return starts


def _rows(
    *,
    tmp_path: Path,
    form: WorkbookFormat,
    columns: Sequence[Column],
    starts: Sequence[str],
) -> list[dict[str, str | None]]:
    table = DECLARED.table
    assert table is not None
    path = tmp_path / f"book.{form}"
    path.write_bytes(homes(form=form, columns=columns))
    layout = SheetLayout(
        sheet=SHEET, title=None, header=HEADER, first_row=HEADER.row + 1, footer=None
    )
    read = after_periods(
        table=table, raw=read_sheet_table(path=path, layout=layout), starts=starts
    )
    return period_rows(table=table, raw=read).collect().to_dicts()


def test_the_starts_are_those_the_source_declares() -> None:
    assert _starts() == ("Change", "Percentage change")
    assert "; ".join(_starts()) == AFTER


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    "after",
    [
        pytest.param(AFTER_YEARS, id="each of them"),
        pytest.param((PERCENTAGE,), id="one of them"),
        pytest.param((PERCENTAGE, CHANGE), id="in another order"),
    ],
)
def test_the_columns_after_the_periods_are_left_out(
    tmp_path: Path, form: WorkbookFormat, after: tuple[Column, ...]
) -> None:
    # Each that is there, as a release that gives the change alone in its
    # last quarter does, and the notes after them read as the id column the
    # table declares, wherever it is
    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=(CODES, NAMES, *YEARS, *after, NOTES),
        starts=_starts(),
    )

    assert rows == ROWS


@pytest.mark.parametrize("form", FORMATS)
def test_columns_after_the_periods_renamed_as_the_year_moves_on_are_left_out(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As a release that adds a year renames them, with no change to the
    # declaration
    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=(CODES, NAMES, *YEARS, ADDED, *MOVED_ON, NOTES),
        starts=_starts(),
    )

    assert [row for row in rows if row["period"] != str(ADDED.header)] == ROWS
    assert [row["value"] for row in rows if row["period"] == str(ADDED.header)] == [
        "1350",
        "660",
        "95",
    ]


@pytest.mark.parametrize("form", FORMATS)
def test_an_id_column_that_starts_as_a_column_after_the_periods_is_read(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # The id columns are found first, by their names, so a start that one
    # of them starts with does not leave it out
    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=(CODES, NAMES, *YEARS, *AFTER_YEARS, NOTES),
        starts=(*_starts(), "Notes", "Area"),
    )

    assert rows == ROWS


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    "columns",
    [
        pytest.param((CODES, NAMES, *YEARS, NOTES), id="left out"),
        pytest.param(
            (
                CODES,
                NAMES,
                *YEARS,
                Column(header="Difference 2016 to 2017", cells=CHANGE.cells),
                NOTES,
            ),
            id="renamed",
        ),
    ],
)
def test_a_table_with_no_column_after_its_periods_as_declared_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, columns: tuple[Column, ...]
) -> None:
    # As a renamed one would be read as a period, so the source is declared
    # again
    with pytest.raises(CleanError) as raised:
        _rows(tmp_path=tmp_path, form=form, columns=columns, starts=_starts())

    assert (
        "params.after_periods says how each column after the table's periods"
        " starts, Change; Percentage change, and no header cell starts so: a"
        " release that renamed them, whose columns would be read as periods, or"
        " left them out"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    ("columns", "stray"),
    [
        pytest.param(
            (CODES, NAMES, *YEARS[:2], *AFTER_YEARS, YEARS[2], NOTES),
            "2017",
            id="a period after them",
        ),
        pytest.param(
            (CODES, NAMES, *YEARS[:2], CHANGE, YEARS[2], PERCENTAGE, NOTES),
            "2017",
            id="one among the periods",
        ),
        pytest.param(
            (CODES, NAMES, *YEARS, *AFTER_YEARS, RANKED, NOTES),
            "Rank in 2017",
            id="a column added after them",
        ),
        pytest.param(
            (CODES, NAMES, *YEARS, CHANGE, RANKED, PERCENTAGE, NOTES),
            "Rank in 2017",
            id="a column added among them",
        ),
    ],
)
def test_a_header_cell_after_the_first_column_after_the_periods_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, columns: tuple[Column, ...], stray: str
) -> None:
    # Whether a period or not, it starts as no column after them does, so it
    # is neither read as a period nor passed over
    with pytest.raises(CleanError) as raised:
        _rows(tmp_path=tmp_path, form=form, columns=columns, starts=_starts())

    first = next(column.header for column in columns if column in AFTER_YEARS)
    assert (
        f"the table's header has {stray} after {first}, the first column after its"
        " periods, and it starts as none of params.after_periods says a column"
        " after them does, Change; Percentage change: a period after them, or a"
        " column a release added, which would be read as a period"
    ) in str(raised.value)

import tomllib
from datetime import date
from typing import TYPE_CHECKING

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from fryer.clean.configured_spreadsheet import build_spreadsheet
from fryer.clean.error import CleanError
from fryer.clean.raw_key import RawKey
from fryer.core.declaration import Declaration
from fryer.core.sheet_layout import Cell, cell_at
from fryer.core.workbook import WorkbookFormat
from tests.clean.visits import ABOVE, CELLS, COVER, HEADING, ROWS, visits
from tests.core.declarations import SPREADSHEET
from tests.core.workbooks import Sheet, Value, workbook

if TYPE_CHECKING:
    from pathlib import Path

FORMATS = list(WorkbookFormat)
DECLARED = Declaration.model_validate(tomllib.loads(SPREADSHEET))
BUILT = pl.DataFrame(
    {
        "site": ["Fixtureland Museum", "Fixture-on-Sea Gallery", "Fixtureland Museum"],
        "month": [date(2024, 1, 1), date(2024, 1, 1), date(2024, 2, 1)],
        "visits": [1200, None, 1300],
        "share": [0.25, None, None],
    },
    schema={
        "site": pl.String,
        "month": pl.Date,
        "visits": pl.Int64,
        "share": pl.Float64,
    },
)


def _built(*, tmp_path: Path, data: bytes) -> pl.DataFrame:
    path = tmp_path / "raw"
    path.write_bytes(data)
    source, table = DECLARED.source, DECLARED.table
    assert source is not None
    assert table is not None
    raw = RawKey(path=path, source=source, key="all", into=tmp_path)
    return build_spreadsheet(table=table, raw=raw).collect()


def _shifted(*, cells: dict[str, Value], rows: int, columns: int) -> dict[str, Value]:
    # Every cell moved, as a release that adds a line or a column before them
    moved = {}
    for reference, value in cells.items():
        cell = cell_at(reference=reference)
        at = Cell(row=cell.row + rows, column=cell.column + columns)
        moved[at.reference()] = value
    return moved


def _swapped(*, cells: dict[str, Value], first: int, second: int) -> dict[str, Value]:
    # Two columns' cells swapped, as a release that orders its columns otherwise
    places = {first: second, second: first}
    swapped = {}
    for reference, value in cells.items():
        cell = cell_at(reference=reference)
        at = Cell(row=cell.row, column=places.get(cell.column, cell.column))
        swapped[at.reference()] = value
    return swapped


@pytest.mark.parametrize("form", FORMATS)
def test_a_table_is_built_from_its_sheet_as_its_columns_declare(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Its markers made nulls, its text cast, its dates read as dates
    data = visits(form=form, cells=CELLS, merged=())

    assert_frame_equal(_built(tmp_path=tmp_path, data=data), BUILT)


@pytest.mark.parametrize("form", FORMATS)
def test_columns_moved_are_read_by_their_names(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # The site and month swapped, read by their names into the same table
    cells = _swapped(cells=CELLS, first=1, second=2)

    built = _built(tmp_path=tmp_path, data=visits(form=form, cells=cells, merged=()))

    assert_frame_equal(built, BUILT)


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    ("cells", "expected"),
    [
        pytest.param(
            {**CELLS, "C4": "Visits\n[note 2]"},
            "Visits [note 1] not in the table, so cannot be renamed",
            id="a header renamed",
        ),
        pytest.param(
            {**CELLS, "E4": "Rate", "E5": 1.5},
            "the source has columns that are not declared: Rate",
            id="a column added",
        ),
        pytest.param(
            _shifted(cells=CELLS, rows=1, columns=0),
            "column B holds values in the table's rows, below B4",
            id="a line added above",
        ),
        pytest.param(
            {
                "A1": ABOVE["A1"],
                "A2": ABOVE["A2"],
                **_shifted(cells={**HEADING, **ROWS}, rows=-1, columns=0),
            },
            "Site, Month, Visits [note 1], Share of total not in the table",
            id="a line taken from above",
        ),
        pytest.param(
            _shifted(cells=CELLS, rows=0, columns=1),
            "the table's header starts at A4, which is blank",
            id="a column added before",
        ),
    ],
)
def test_a_layout_changed_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, cells: dict[str, Value], expected: str
) -> None:
    with pytest.raises(CleanError) as raised:
        _built(tmp_path=tmp_path, data=visits(form=form, cells=cells, merged=()))

    assert expected in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_a_sheet_renamed_fails_the_build(tmp_path: Path, form: WorkbookFormat) -> None:
    data = workbook(form=form, sheets=[COVER, Sheet(name="Table 1", cells=CELLS)])

    with pytest.raises(CleanError) as raised:
        _built(tmp_path=tmp_path, data=data)

    assert "the workbook has no sheet Table_1, only Cover, Table 1" in str(raised.value)

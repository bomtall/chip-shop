import tomllib
from typing import TYPE_CHECKING

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from fryer.clean.across_sheets import read_sheets
from fryer.clean.configured_spreadsheet import build_spreadsheet
from fryer.clean.error import CleanError
from fryer.clean.raw_key import RawKey
from fryer.core.declaration import Declaration
from fryer.core.sheet_layout import layout_of
from fryer.core.workbook import WorkbookFormat
from tests.clean.homes import CODES, COLUMNS, NAMES, NOTES, YEARS, Column, laid_out
from tests.clean.sheet_tables import read_sheet_table
from tests.core.declarations import (
    OTHER_SHEETS,
    REGIONS,
    SHEETS_KEY,
    SHEETS_SPREADSHEET,
    WIDE_SPREADSHEET,
)
from tests.core.workbooks import FORMATS, Sheet, workbook

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from fryer.core.declaration import Source

ACROSS = Declaration.model_validate(tomllib.loads(SHEETS_SPREADSHEET))
ONE = Declaration.model_validate(tomllib.loads(WIDE_SPREADSHEET))
NORTH, SOUTH = REGIONS
# The south's homes, each figure its own, as each sheet gives its region's
SOUTH_YEARS = (
    Column(header=2015, cells=(800, 410, None)),
    Column(header=2016, cells=("[x]", 420, 95)),
    Column(header="2017", cells=(830, "..", 97)),
)
SOUTH_COLUMNS = (CODES, NAMES, *SOUTH_YEARS, NOTES)
# The workbook's cover and notes, which the table is not read from
OTHERS = [Sheet(name=name, cells={"A1": f"Synthetic {name}"}) for name in OTHER_SHEETS]


def _regions(
    *, north: Sequence[Column], south: Sequence[Column], others: Sequence[Sheet]
) -> list[Sheet]:
    # The workbook's sheets: the others, then a region each, laid out alike
    return [
        *others,
        Sheet(name=NORTH, cells=laid_out(columns=north)),
        Sheet(name=SOUTH, cells=laid_out(columns=south)),
    ]


def _path(*, tmp_path: Path, form: WorkbookFormat, sheets: Sequence[Sheet]) -> Path:
    path = tmp_path / f"book.{form}"
    path.write_bytes(workbook(form=form, sheets=sheets))
    return path


def _alone(
    *, tmp_path: Path, form: WorkbookFormat, name: str, columns: Sequence[Column]
) -> Path:
    # A region's sheet alone, as the table of one sheet is laid out
    path = tmp_path / f"{name}.{form}"
    sheet = Sheet(name="Table_2", cells=laid_out(columns=columns))
    path.write_bytes(workbook(form=form, sheets=[sheet]))
    return path


# Each region's columns, in the order the source names its sheet
EACH = tuple(zip(REGIONS, (COLUMNS, SOUTH_COLUMNS), strict=True))


def _source(*, declared: Declaration) -> Source:
    assert declared.source is not None
    return declared.source


def _read(*, tmp_path: Path, form: WorkbookFormat, sheets: Sequence[Sheet]) -> str:
    # What the read across the regions' sheets refuses
    path = _path(tmp_path=tmp_path, form=form, sheets=sheets)
    with pytest.raises(CleanError) as raised:
        read_sheets(path=path, source=_source(declared=ACROSS))
    return str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_a_table_is_read_across_its_sheets_each_row_with_its_sheets_name(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Each sheet's rows as read_sheet_table reads them, the north's then the
    # south's, as the source names them, each with its sheet's name after
    sheets = _regions(north=COLUMNS, south=SOUTH_COLUMNS, others=OTHERS)
    path = _path(tmp_path=tmp_path, form=form, sheets=sheets)
    layout = layout_of(source=_source(declared=ONE))
    alone = [
        read_sheet_table(
            path=_alone(tmp_path=tmp_path, form=form, name=name, columns=columns),
            layout=layout,
        ).with_columns(pl.lit(name).alias(SHEETS_KEY))
        for name, columns in EACH
    ]

    read = read_sheets(path=path, source=_source(declared=ACROSS)).collect()

    assert_frame_equal(read, pl.concat(alone).collect())
    assert read[SHEETS_KEY].to_list() == [NORTH] * 3 + [SOUTH] * 3


@pytest.mark.parametrize("form", FORMATS)
def test_a_table_read_across_sheets_builds_a_row_for_each_sheet_area_and_year(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As each sheet's table builds alone, each row keyed by its sheet's name
    path = _path(
        tmp_path=tmp_path,
        form=form,
        sheets=_regions(north=COLUMNS, south=SOUTH_COLUMNS, others=OTHERS),
    )
    table, source = ACROSS.table, _source(declared=ACROSS)
    assert table is not None
    one = ONE.table
    assert one is not None
    alone = [
        build_spreadsheet(
            table=one,
            raw=RawKey(
                path=_alone(tmp_path=tmp_path, form=form, name=name, columns=columns),
                source=_source(declared=ONE),
                key="all",
                into=tmp_path,
            ),
        )
        .collect()
        .with_columns(pl.lit(name).alias(SHEETS_KEY))
        for name, columns in EACH
    ]
    expected = pl.concat(alone).select(list(table.columns))

    raw = RawKey(path=path, source=source, key="all", into=tmp_path)
    built = build_spreadsheet(table=table, raw=raw).collect()

    assert_frame_equal(built, expected)
    assert built.height == len(alone[0]) + len(alone[1])


def test_a_workbook_of_no_other_sheets_is_read_across_its_sheets(
    tmp_path: Path,
) -> None:
    # Where the source passes none over
    text = SHEETS_SPREADSHEET.replace('sheets_passed_over = "Cover; Notes"\n', "", 1)
    assert text != SHEETS_SPREADSHEET
    source = _source(declared=Declaration.model_validate(tomllib.loads(text)))
    path = _path(
        tmp_path=tmp_path,
        form=WorkbookFormat.ODS,
        sheets=_regions(north=COLUMNS, south=SOUTH_COLUMNS, others=()),
    )

    read = read_sheets(path=path, source=source).collect()

    assert read[SHEETS_KEY].to_list() == [NORTH] * 3 + [SOUTH] * 3


@pytest.mark.parametrize("form", FORMATS)
def test_a_sheet_a_release_adds_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Whether or not it is laid out as the others
    east = Sheet(name="Fixture East", cells=laid_out(columns=COLUMNS))
    sheets = [*_regions(north=COLUMNS, south=SOUTH_COLUMNS, others=OTHERS), east]

    assert (
        "the workbook has sheets Fixture East, which neither params.sheets nor"
        " params.sheets_passed_over names: a sheet a release added or renamed"
    ) in _read(tmp_path=tmp_path, form=form, sheets=sheets)


@pytest.mark.parametrize("form", FORMATS)
def test_a_sheet_a_release_renames_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Named by its new name, which no param names
    north, south = (
        Sheet(name=name, cells=laid_out(columns=columns))
        for name, columns in ((NORTH, COLUMNS), ("Fixture South West", SOUTH_COLUMNS))
    )

    assert (
        "the workbook has sheets Fixture South West, which neither params.sheets"
        " nor params.sheets_passed_over names"
    ) in _read(tmp_path=tmp_path, form=form, sheets=[*OTHERS, north, south])


@pytest.mark.parametrize(
    "dropped", [NORTH, OTHER_SHEETS[1]], ids=["a sheet read", "a sheet passed over"]
)
def test_a_sheet_a_release_drops_fails_the_build(tmp_path: Path, dropped: str) -> None:
    sheets = [
        sheet
        for sheet in _regions(north=COLUMNS, south=SOUTH_COLUMNS, others=OTHERS)
        if sheet.name != dropped
    ]

    assert (
        f"the workbook has no sheet {dropped}, which params.sheets or"
        " params.sheets_passed_over names: a sheet a release dropped or renamed"
    ) in _read(tmp_path=tmp_path, form=WorkbookFormat.XLSX, sheets=sheets)


@pytest.mark.parametrize(
    ("south", "expected"),
    [
        pytest.param(
            (CODES, NAMES, *SOUTH_YEARS[:2], NOTES),
            "its header's column E is Notes, where Fixture North's is 2017",
            id="a year fewer",
        ),
        pytest.param(
            (*SOUTH_COLUMNS, Column(header="2018", cells=(1, 2, 3))),
            "its header's column G is 2018, where Fixture North's is blank",
            id="a column more",
        ),
        pytest.param(
            (CODES, NAMES, *SOUTH_YEARS),
            "its header's column F is blank, where Fixture North's is Notes",
            id="a column fewer at its end",
        ),
        pytest.param(
            (NAMES, CODES, *SOUTH_YEARS, NOTES),
            "its header's column A is Area name, where Fixture North's is Area code",
            id="its columns in another order",
        ),
    ],
)
@pytest.mark.parametrize("form", FORMATS)
def test_a_sheet_headed_otherwise_than_the_first_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, south: Sequence[Column], expected: str
) -> None:
    sheets = _regions(north=COLUMNS, south=south, others=OTHERS)

    message = _read(tmp_path=tmp_path, form=form, sheets=sheets)

    assert (
        "sheet Fixture South is headed otherwise than sheet Fixture North, the"
        " first params.sheets names: "
    ) in message
    assert expected in message
    assert "and each sheet a table is read across is laid out alike" in message


def test_a_sheet_laid_out_otherwise_fails_as_its_table_does(tmp_path: Path) -> None:
    # Its header a row lower, so the layout's cell holds the notes above it,
    # and the header's next cell is blank
    cells = {
        f"{reference[0]}{int(reference[1:]) + 1}": value
        for reference, value in laid_out(columns=SOUTH_COLUMNS).items()
    }
    sheets = [*OTHERS, Sheet(name=NORTH, cells=laid_out(columns=COLUMNS))]

    message = _read(
        tmp_path=tmp_path,
        form=WorkbookFormat.ODS,
        sheets=[*sheets, Sheet(name=SOUTH, cells=cells)],
    )

    assert "column B holds values in the table's rows, below B3" in message


def test_a_sheet_whose_header_names_the_column_of_sheets_fails(
    tmp_path: Path,
) -> None:
    # Which would be read into it, then replaced by its sheet's name
    region = Column(header=SHEETS_KEY, cells=("North", "North", "North"))
    columns = (*COLUMNS, region)
    sheets = _regions(north=columns, south=(*SOUTH_COLUMNS, region), others=OTHERS)

    assert (
        "sheet Fixture North's header has a column region, the name of the column"
        " params.sheets_keyed_by adds"
    ) in _read(tmp_path=tmp_path, form=WorkbookFormat.XLSX, sheets=sheets)


def test_a_file_that_is_no_workbook_fails_the_build(tmp_path: Path) -> None:
    path = tmp_path / "book.ods"
    path.write_bytes(b"Area code,2015\nE99000001,1200\n")

    with pytest.raises(CleanError) as raised:
        read_sheets(path=path, source=_source(declared=ACROSS))

    assert (
        "not an XLSX, ODS or XLS workbook, as neither a zip nor a compound file"
    ) in str(raised.value)


def test_a_table_on_one_sheet_is_read_as_before(tmp_path: Path) -> None:
    path = _path(
        tmp_path=tmp_path,
        form=WorkbookFormat.XLS,
        sheets=[Sheet(name="Table_2", cells=laid_out(columns=(CODES, *YEARS)))],
    )
    source = _source(declared=ONE)

    read = read_sheets(path=path, source=source).collect()

    expected = read_sheet_table(path=path, layout=layout_of(source=source))
    assert_frame_equal(read, expected.collect())

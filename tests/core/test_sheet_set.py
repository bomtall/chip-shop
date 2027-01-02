from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import Source
from fryer.core.load import DeclarationError, load_declaration
from fryer.core.sheet_layout import Cell, LayoutError, SheetLayout, layout_of
from fryer.core.sheet_set import (
    SHEETS,
    SHEETS_KEYED_BY,
    SHEETS_PASSED_OVER,
    SheetSet,
    layouts_of,
    sheet_set_of,
)
from tests.core.declarations import (
    GROUPED_SPREADSHEET,
    OTHER_SHEETS,
    QUARTER_SPREADSHEET,
    REGIONS,
    SHEETS_COLUMN,
    SHEETS_KEY,
    SHEETS_PARAMS,
    SHEETS_SPREADSHEET,
    across_sheets,
    write_declaration,
)

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

FETCH = {
    "fetch": "http_spreadsheet",
    "url": "https://data.example.org/homes-{key}.ods",
    "hosts": ["data.example.org"],
    "terms": "https://data.example.org/terms",
}
TITLE = "Table 2: Synthetic homes by area and year"
# A table read across two sheets of regions, beside a cover and notes, under
# a title, its header at A3
PARAMS: dict[str, str | bool] = {
    "media_type": "application/vnd.oasis.opendocument.spreadsheet",
    SHEETS: "Fixture North ; Fixture South",
    SHEETS_KEYED_BY: SHEETS_KEY,
    SHEETS_PASSED_OVER: "Cover;Notes",
    "header": "A3",
    "title": TITLE,
}


def _source(*, params: Mapping[str, str | float | bool]) -> Source:
    return Source.model_validate({**FETCH, "params": params})


def test_a_table_is_read_across_the_sheets_its_source_names() -> None:
    # Each sheet's name less the spaces beside a semicolon, as a label is read
    sheets = sheet_set_of(source=_source(params=PARAMS))

    assert sheets == SheetSet(
        read=REGIONS, keyed_by=SHEETS_KEY, passed_over=OTHER_SHEETS
    )


def test_each_sheet_a_table_is_read_across_is_laid_out_alike() -> None:
    layouts = layouts_of(source=_source(params=PARAMS))

    assert layouts == tuple(
        SheetLayout(
            sheet=sheet,
            title=TITLE,
            header=Cell(row=3, column=1),
            units_row=False,
            first_row=4,
            footer=None,
        )
        for sheet in REGIONS
    )


def test_a_workbook_of_no_other_sheets_passes_none_over() -> None:
    params = {
        name: value for name, value in PARAMS.items() if name != SHEETS_PASSED_OVER
    }

    sheets = sheet_set_of(source=_source(params=params))

    assert sheets is not None
    assert sheets.passed_over == ()


def test_a_table_on_one_sheet_is_read_from_it_as_before() -> None:
    params = {"media_type": "text/csv", "sheet": "Table_2", "header": "A3"}
    source = _source(params=params)

    assert sheet_set_of(source=source) is None
    assert layouts_of(source=source) == (layout_of(source=source),)


def _without(*, name: str) -> dict[str, str | bool]:
    return {each: value for each, value in PARAMS.items() if each != name}


@pytest.mark.parametrize(
    ("params", "expected"),
    [
        pytest.param(
            {**_without(name=SHEETS), "sheet": "Table_2"},
            "params.sheets_keyed_by and params.sheets_passed_over say how a table is"
            " read across a workbook's sheets, so are given only with params.sheets",
            id="a column of sheets, of one sheet",
        ),
        pytest.param(
            {
                **_without(name=SHEETS),
                "sheet": "Table_2",
                SHEETS_KEYED_BY: SHEETS_KEY,
            },
            "are given only with params.sheets",
            id="a column of sheets alone",
        ),
        pytest.param(
            {
                name: value
                for name, value in PARAMS.items()
                if name not in (SHEETS, SHEETS_KEYED_BY)
            },
            "are given only with params.sheets",
            id="other sheets alone",
        ),
        pytest.param(
            {**PARAMS, "sheet": "Table_2"},
            "params.sheets names the sheets the table is read across, in place of"
            " params.sheet, so a source gives one or the other",
            id="a sheet too",
        ),
        pytest.param(
            _without(name=SHEETS_KEYED_BY),
            "params.sheets is given with params.sheets_keyed_by, the name of the"
            " column the reader adds, holding each row's sheet's name, as rows of"
            " two sheets may share every other key",
            id="no column of sheets",
        ),
        pytest.param(
            {**PARAMS, SHEETS_KEYED_BY: 5},
            "params.sheets_keyed_by is text: the name of the column the reader"
            " adds, holding each row's sheet's name",
            id="a column of sheets that is no text",
        ),
        pytest.param(
            {**PARAMS, SHEETS: "Fixture North"},
            "params.sheets names 2 sheets at least, as one is params.sheet's to"
            " name: Fixture North",
            id="one sheet",
        ),
        pytest.param(
            {**PARAMS, SHEETS: "Fixture North; ; Fixture South"},
            "params.sheets is the names of the sheets the table is read across,"
            " parted by ;, and none of them empty",
            id="a sheet of no name",
        ),
        pytest.param(
            {**PARAMS, SHEETS_PASSED_OVER: "Cover;"},
            "params.sheets_passed_over is the names of the workbook's other sheets,"
            " parted by ;, and none of them empty",
            id="another sheet of no name",
        ),
        pytest.param(
            {**PARAMS, SHEETS: "Fixture North; Fixture South; Fixture North"},
            "params.sheets and params.sheets_passed_over name Fixture North more"
            " than once",
            id="a sheet read twice",
        ),
        pytest.param(
            {**PARAMS, SHEETS_PASSED_OVER: "Cover; Notes; Fixture South"},
            "params.sheets and params.sheets_passed_over name Fixture South more"
            " than once",
            id="a sheet read and passed over",
        ),
        pytest.param(
            _without(name="header"),
            "http_spreadsheet needs params.header: the first cell of the table's"
            " header, as A6",
            id="no header",
        ),
    ],
)
def test_the_sheets_a_table_is_read_across_are_refused_unless_whole(
    params: Mapping[str, str | float | bool], expected: str
) -> None:
    with pytest.raises(LayoutError) as raised:
        layouts_of(source=_source(params=params))

    assert expected in str(raised.value)


def _problems(*, tmp_path: Path, text: str) -> str:
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)
    with pytest.raises(DeclarationError) as raised:
        load_declaration(path=path)
    return str(raised.value)


def test_a_table_read_across_sheets_loads(tmp_path: Path) -> None:
    path = write_declaration(
        directory=tmp_path, name="example.homes", text=SHEETS_SPREADSHEET
    )

    declaration = load_declaration(path=path)

    assert declaration.source is not None
    assert declaration.source.params[SHEETS] == "; ".join(REGIONS)
    assert declaration.table is not None
    assert declaration.table.primary_key[0] == SHEETS_KEY


SHEETS_DECLARED = (
    "table: params.sheets_keyed_by reads each row with its sheet's name, adding"
    " region, so the table declares it, a str read by its own name alone, and"
    " keys by it, as rows of two sheets may share every other key"
)
SHEETS_KEYED = 'primary_key = ["region", "area_code", "period"]'


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        pytest.param(
            f'sheets_keyed_by = "{SHEETS_KEY}"',
            'sheets_keyed_by = "sheet"',
            SHEETS_DECLARED.replace(f"adding {SHEETS_KEY}", "adding sheet", 1),
            id="the column undeclared",
        ),
        pytest.param(
            SHEETS_COLUMN,
            SHEETS_COLUMN.replace('"str"', '"i64"'),
            SHEETS_DECLARED,
            id="the column a number",
        ),
        pytest.param(
            SHEETS_COLUMN,
            f'{SHEETS_COLUMN.rstrip()}\nsource_name = "Region"\n\n',
            SHEETS_DECLARED,
            id="the column read from a header cell",
        ),
        pytest.param(
            SHEETS_KEYED,
            'primary_key = ["area_code", "period"]',
            SHEETS_DECLARED,
            id="not keyed by it",
        ),
        pytest.param(
            f'sheets_keyed_by = "{SHEETS_KEY}"',
            'sheets_keyed_by = "period"',
            "source.params: params.sheets_keyed_by names period, which"
            " params.period_columns adds once the sheet's own rows are read, so it"
            " would hold both",
            id="the column of periods",
        ),
        pytest.param(
            "period_columns = true\n",
            'period_columns = true\nrows_elsewhere_by = "region"\n'
            'rows_elsewhere = "Fixture North"\n',
            "source.params: params.rows_elsewhere_by names region, which"
            " params.sheets_keyed_by adds once the sheet's own rows are read, so it"
            " tells none of them",
            id="rows elsewhere by their sheet",
        ),
        pytest.param(
            "period_columns = true\n",
            'period_columns = true\nrolling_periods = "area_name"\n',
            "source.params: params.rolling_periods reads each row by the row above it",
            id="rolling periods",
        ),
        pytest.param(
            'fetch = "http_spreadsheet"\n',
            'fetch = "http_file"\n',
            "source.params: params.sheets is read by the config-driven build of a"
            " workbook's table alone, so a source of no table, of one with a build"
            " of its own, or of no workbook, gives none",
            id="no build reads them",
        ),
        pytest.param(
            'sheets_keyed_by = "region"\n',
            "",
            "source.params: params.sheets is given with params.sheets_keyed_by",
            id="no column of sheets",
        ),
    ],
)
def test_a_table_read_across_sheets_is_checked_as_it_loads(
    tmp_path: Path, old: str, new: str, expected: str
) -> None:
    # Before anything is fetched, as each layout parameter is
    assert old in SHEETS_SPREADSHEET
    text = SHEETS_SPREADSHEET.replace(old, new, 1)

    assert expected in _problems(tmp_path=tmp_path, text=text)


# The prices' quarters read across the regions' sheets, as their sheets' names
# and the column of each row's
QUARTERS_ACROSS = (
    QUARTER_SPREADSHEET.replace('sheet = "1"\n', SHEETS_PARAMS, 1)
    .replace(
        'primary_key = ["quarter"]', f'primary_key = ["{SHEETS_KEY}", "quarter"]', 1
    )
    .replace(
        "[table.columns.quarter]\n", f"{SHEETS_COLUMN}[table.columns.quarter]\n", 1
    )
)


@pytest.mark.parametrize(
    ("text", "param"),
    [
        # Each row read with the group row at or above it
        pytest.param(
            across_sheets(text=GROUPED_SPREADSHEET), "group_rows", id="group rows"
        ),
        # Each quarter judged by the one above it, which must be the quarter
        # before it
        pytest.param(QUARTERS_ACROSS, "quarter_cells", id="quarters"),
    ],
)
def test_a_table_read_by_the_row_above_is_not_read_across_sheets(
    tmp_path: Path, text: str, param: str
) -> None:
    # Which, on the first rows of a sheet, would be the last of the sheet
    # before; rolling periods are refused alike, as a test above holds
    assert SHEETS_PARAMS in text
    assert SHEETS_COLUMN in text

    assert (
        f"source.params: params.{param} reads each row by the row above it,"
        " which, in a table read across sheets, may be the last of the sheet"
        " before, so a source gives it only without params.sheets"
    ) in _problems(tmp_path=tmp_path, text=text)

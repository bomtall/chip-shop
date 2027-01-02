import tomllib
from datetime import date, datetime, time
from typing import TYPE_CHECKING

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from fryer.clean.configured_spreadsheet import build_spreadsheet
from fryer.clean.error import CleanError
from fryer.clean.period_cells import PUBLISHED_DAY
from fryer.clean.raw_key import RawKey
from fryer.core.declaration import Declaration
from fryer.core.sheet_layout import Cell, cell_at
from fryer.core.workbook import WorkbookFormat
from tests.clean.homes import (
    AFTER_YEARS,
    BEFORE_YEARS,
    CHANGE,
    CODES,
    COLUMNS,
    EMPHASISED,
    NAMES,
    NOTES,
    YEARS,
    YEARS_ENDING,
    Column,
    homes,
)
from tests.clean.visits import ABOVE, CELLS, COVER, HEADING, ROWS, visits
from tests.core.declarations import (
    AFTER,
    AFTER_SPREADSHEET,
    AFTER_UNIT_SPREADSHEET,
    BEFORE,
    BEFORE_SPREADSHEET,
    BEFORE_UNIT_SPREADSHEET,
    CAPITALS_SPREADSHEET,
    COMMAS_SPREADSHEET,
    DAY_COLUMN,
    ELSEWHERE_SPREADSHEET,
    FLAGGED_PERIOD_SPREADSHEET,
    FLAGGED_SPREADSHEET,
    FLAGGED_UNITS_ROW_SPREADSHEET,
    GROUPED_MAP,
    GROUPED_SPREADSHEET,
    HOMES_UNIT,
    KEYLESS,
    KEYLESS_SPREADSHEET,
    MARKED_SPREADSHEET,
    MONTHS_SPREADSHEET,
    PART_YEARS_SPREADSHEET,
    PERIOD_SPREADSHEET,
    PROVISIONAL_FLAG,
    QUARTER_SPREADSHEET,
    ROLLING_SPREADSHEET,
    SPREADSHEET,
    SUBTOTALS,
    SUBTOTALS_SPREADSHEET,
    UNIT_SPREADSHEET,
    UNITS_ROW_SPREADSHEET,
    WIDE_SPREADSHEET,
    YEARLY_SPREADSHEET,
)
from tests.core.workbooks import FORMATS, Sheet, Value, workbook

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path


DECLARED = Declaration.model_validate(tomllib.loads(SPREADSHEET))
WIDE = Declaration.model_validate(tomllib.loads(WIDE_SPREADSHEET))
UNITS = Declaration.model_validate(tomllib.loads(UNIT_SPREADSHEET))
PART_YEARS = Declaration.model_validate(tomllib.loads(PART_YEARS_SPREADSHEET))
UNITS_ROW = Declaration.model_validate(tomllib.loads(UNITS_ROW_SPREADSHEET))
# The homes' years, each headed with their unit, with no space before it, or
# none, as a release may head them
UNIT_YEARS = tuple(
    Column(header=header, cells=year.cells)
    for header, year in zip(
        (f"2015 ({HOMES_UNIT})", f"2016({HOMES_UNIT}) [r]", "2017"), YEARS, strict=True
    )
)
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

# The homes, a row for each area and year, in the order the sheet reads:
# every marker null and the empty cell no row
HOMES = pl.DataFrame(
    {
        "area_code": ["E99000001"] * 3 + ["E99000002"] * 3 + ["E99000003"] * 2,
        "area_name": ["Fixtureland"] * 3
        + ["Fixture-on-Sea"] * 3
        + ["Fixture Vale"] * 2,
        "notes": ["[note 1]"] * 3 + [None] * 3 + ["[note 2]"] * 2,
        "period": [2015, 2016, 2017, 2015, 2016, 2017, 2016, 2017],
        "value": [1200, 1250, 1300, None, None, 655, None, None],
    },
    schema={
        "area_code": pl.String,
        "area_name": pl.String,
        "notes": pl.String,
        "period": pl.Int64,
        "value": pl.Int64,
    },
)

# The homes with their years ending in a month after the calendar years: each
# area's calendar years, then its years ending in a month, each read as its
# year, keyed apart by its kind and with its month beside it, the year ending
# in December among them, of the year and the figures of a calendar year. Each
# row's month and kind
OWN = (None, False)
SEPTEMBER, DECEMBER = ("September", True), ("December", True)
AREA_KINDS = [OWN, OWN, OWN, SEPTEMBER, DECEMBER]
KINDS = [*AREA_KINDS, *AREA_KINDS, OWN, OWN, DECEMBER]
HOMES_ENDING = pl.DataFrame(
    {
        "area_code": ["E99000001"] * 5 + ["E99000002"] * 5 + ["E99000003"] * 3,
        "area_name": ["Fixtureland"] * 5
        + ["Fixture-on-Sea"] * 5
        + ["Fixture Vale"] * 3,
        "notes": ["[note 1]"] * 5 + [None] * 5 + ["[note 2]"] * 3,
        "period": [2015, 2016, 2017, 2016, 2017] * 2 + [2016, 2017, 2017],
        "period_month": [month for month, _ in KINDS],
        "month_named": [named for _, named in KINDS],
        "value": [1200, 1250, 1300, 1240, 1300, None, None, 655, None, 655]
        + [None] * 3,
    },
    schema={
        "area_code": pl.String,
        "area_name": pl.String,
        "notes": pl.String,
        "period": pl.Int64,
        "period_month": pl.String,
        "month_named": pl.Boolean,
        "value": pl.Int64,
    },
)

# Rows of the homes' subtotals with no code, as many as SUBTOTALS_SPREADSHEET
# counts, one leading the first two areas and one the third, each one's cells
# by column, a figure, a marker or nothing
SUBTOTAL_CELLS: tuple[tuple[Value | None, Value | None], ...] = (
    (None, None),
    ("Synthetic towns", "Synthetic villages"),
    (1200, None),
    (1250, "[c]"),
    (1955, "[z]"),
    (None, "[note 2]"),
)
# And their cells of the years ending in a month after the calendar years
ENDING_SUBTOTALS: tuple[tuple[Value | None, Value | None], ...] = (
    (1240, None),
    (1955, "[z]"),
)

# Rows below the visits with no site, as many as KEYLESS_SPREADSHEET counts,
# each carrying nothing, a count of 0 or none and no share
NO_SITE: dict[str, Value] = {"B8": date(2024, 2, 1), "C8": 0, "B9": date(2024, 3, 1)}

# The visits' counts and the homes' figures written as text, a comma between
# their thousands, one of the homes marked revised, as GOV.UK's tables of
# Defra's and DCMS's write some
COMMAED: dict[str, Value] = {"C5": "1,200", "C7": "1,300"}
TEXT_YEARS = (
    Column(header=2015, cells=("1,200", "[x]", None)),
    Column(header=2016, cells=("1,250 [r]", "..", "[c]")),
    Column(header="2017", cells=("1,300", 655, "[z]")),
)
# Which of the homes' rows is marked so
MARKED = [False, True, False, False, False, False, False, False]
# The homes' last year headed as revised, and which rows are marked once it
# is: each of that year's too, its marker's among them
HEADED_YEARS = (*TEXT_YEARS[:2], Column(header="2017 [r]", cells=TEXT_YEARS[2].cells))
HEADED_MARKED = [False, True, True, False, False, True, False, True]
# The homes' years headed with a period's marks, revised, provisional or both,
# beside a note that is neither, and which rows each marks: every figure of
# its year, a marker's too
MARKED_YEARS = tuple(
    Column(header=header, cells=year.cells)
    for header, year in zip(
        ("2015 [r] [Note 5]", "2016 [note 1]", "2017 [p] [r]"), YEARS, strict=True
    )
)
HEADED_REVISED = [True, False, True, True, False, True, False, True]
HEADED_PROVISIONAL = [False, False, True, False, False, True, False, True]

# A year a release adds after the homes' last
ADDED_YEAR = 2018
# Each site read to a code of its own, as a column a map reads is
SITES = {"Fixtureland Museum": "museum", "Fixture-on-Sea Gallery": "gallery"}

# Why a table of a column of dates read by a time_format whose days it does
# not declare as the reader writes them fails its build
UNDECLARED_DAY = (
    "params.period_cells adds published_day beside month, a column of dates read"
    " by a time_format, the day a date cell gives where it is not the first day"
    ' of the period it falls in, so the table declares it as dtype = "date" and'
    " nothing else, read by its own name in ISO 8601, as the reader writes it"
)

# A sheet named by its number, titled with notes after its title, of a row a
# period, each period's cell as a test says
NUMBERED = "1"
TITLED: dict[str, Value] = {
    "A1": "Synthetic prices, by area [note 1] [note 2]",
    "A2": "This worksheet contains one table.",
}
PRICES = (1200, 1250, "[x]", 1300)


def _periods(*, header: str, cells: tuple[Value, ...]) -> dict[str, Value]:
    rows: dict[str, Value] = {"A3": header, "B3": "Fixtureland"}
    for row, (period, price) in enumerate(zip(cells, PRICES, strict=True), start=4):
        rows[f"A{row}"] = period
        rows[f"B{row}"] = price
    return {**TITLED, **rows}


def _prices(*, period: pl.Series) -> pl.DataFrame:
    return pl.DataFrame(
        [period, pl.Series("price", [1200, 1250, None, 1300], dtype=pl.Int64)]
    )


def _monthly_prices(
    *, months: Sequence[date], days: Sequence[date | None]
) -> pl.DataFrame:
    # Beside the day each month's date cell gives where it is not the first
    return _prices(period=pl.Series("month", months)).with_columns(
        pl.Series(PUBLISHED_DAY, days, dtype=pl.Date)
    )


def _built(*, tmp_path: Path, data: bytes, declared: Declaration) -> pl.DataFrame:
    path = tmp_path / "raw"
    path.write_bytes(data)
    source, table = declared.source, declared.table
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

    assert_frame_equal(_built(tmp_path=tmp_path, data=data, declared=DECLARED), BUILT)


@pytest.mark.parametrize("form", FORMATS)
def test_whitespace_at_the_ends_of_a_text_cell_is_left_out(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Of every kind, in a key's cells and in a value's: each site, its column
    # mapped, is read to its code; [x] and .. are markers made null; 1300 is
    # a number cast; and D7, whitespace alone, is null, as an empty cell is.
    # Read untrimmed, each but D7, which 16.0 read as null, fails the build
    old = 'source_name = "Site"\n'
    assert old in SPREADSHEET
    listed = ", ".join(f'"{site}" = "{code}"' for site, code in SITES.items())
    mapped = Declaration.model_validate(
        tomllib.loads(SPREADSHEET.replace(old, f"{old}map = {{ {listed} }}\n", 1))
    )
    spaced: dict[str, Value] = {
        "A5": " Fixtureland Museum\t",
        "A6": "\xa0Fixture-on-Sea Gallery\n",
        "A7": "Fixtureland Museum\r\n",
        "C6": "\t[x]\xa0",
        "C7": " 1300\n",
        "D6": "\n.. ",
        "D7": " \t\r\n\xa0 ",
    }
    data = visits(form=form, cells={**CELLS, **spaced}, merged=())

    assert_frame_equal(
        _built(tmp_path=tmp_path, data=data, declared=mapped),
        BUILT.with_columns(pl.col("site").replace_strict(SITES)),
    )


def _month_as(*, dtype: str) -> Declaration:
    # The visits with their month declared of another dtype
    old = '[table.columns.month]\ndtype = "date"\n'
    assert old in SPREADSHEET
    return Declaration.model_validate(
        tomllib.loads(
            SPREADSHEET.replace(old, f'[table.columns.month]\ndtype = "{dtype}"\n')
        )
    )


# A time of day alone, and midnight, which read as their times
TIMES_OF_DAY = [time(12, 30, 5), time(0, 0)]


@pytest.mark.parametrize("form", [WorkbookFormat.XLSX, WorkbookFormat.XLS])
@pytest.mark.parametrize("when", TIMES_OF_DAY, ids=str)
def test_a_time_of_day_is_built_as_its_time_in_a_column_of_text(
    tmp_path: Path, form: WorkbookFormat, when: time
) -> None:
    # A time of day is a value of its own, which a column of text keeps
    data = visits(form=form, cells={**CELLS, "B5": when}, merged=())

    built = _built(tmp_path=tmp_path, data=data, declared=_month_as(dtype="str"))

    assert built["month"].to_list() == [when.isoformat(), "2024-01-01", "2024-02-01"]


@pytest.mark.parametrize("form", [WorkbookFormat.XLSX, WorkbookFormat.XLS])
@pytest.mark.parametrize(
    ("dtype", "day"),
    [("date", date(2024, 1, 1)), ("datetime", datetime(2024, 1, 1, 9, 30))],  # noqa: DTZ001 - a sheet's time has no zone
    ids=["date", "datetime"],
)
@pytest.mark.parametrize("when", TIMES_OF_DAY, ids=str)
def test_a_time_of_day_fails_the_build_of_a_column_of_dates(
    tmp_path: Path, form: WorkbookFormat, dtype: str, day: date, when: time
) -> None:
    # Not read as a day of 1899, day 0, which is no date, among days that
    # read as the column declares
    cells = {**CELLS, "B5": when, "B6": day, "B7": day}
    data = visits(form=form, cells=cells, merged=())

    with pytest.raises(pl.exceptions.InvalidOperationError) as raised:
        _built(tmp_path=tmp_path, data=data, declared=_month_as(dtype=dtype))

    assert f"failed in column 'month' for 1 out of 1 values: [\"{when}\"]" in str(
        raised.value
    )


@pytest.mark.parametrize("form", FORMATS)
def test_columns_moved_are_read_by_their_names(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # The site and month swapped, read by their names into the same table
    cells = _swapped(cells=CELLS, first=1, second=2)

    built = _built(
        tmp_path=tmp_path,
        data=visits(form=form, cells=cells, merged=()),
        declared=DECLARED,
    )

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
        _built(
            tmp_path=tmp_path,
            data=visits(form=form, cells=cells, merged=()),
            declared=DECLARED,
        )

    assert expected in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_a_sheet_renamed_fails_the_build(tmp_path: Path, form: WorkbookFormat) -> None:
    data = workbook(form=form, sheets=[COVER, Sheet(name="Table 1", cells=CELLS)])

    with pytest.raises(CleanError) as raised:
        _built(tmp_path=tmp_path, data=data, declared=DECLARED)

    assert "the workbook has no sheet Table_1, only Cover, Table 1" in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_a_source_that_says_its_periods_are_not_columns_reads_as_before(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    old = 'header = "A4"\n'
    assert old in SPREADSHEET
    text = SPREADSHEET.replace(old, f"{old}period_columns = false\n", 1)
    declared = Declaration.model_validate(tomllib.loads(text))
    data = visits(form=form, cells=CELLS, merged=())

    assert_frame_equal(_built(tmp_path=tmp_path, data=data, declared=declared), BUILT)


@pytest.mark.parametrize("form", FORMATS)
def test_a_table_of_period_columns_is_built_as_a_row_for_each_id_and_period(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Its periods and values cast as declared, from headers written as
    # numbers and as text alike
    data = homes(form=form, columns=COLUMNS)

    assert_frame_equal(_built(tmp_path=tmp_path, data=data, declared=WIDE), HOMES)


@pytest.mark.parametrize("form", FORMATS)
def test_a_period_whose_header_gives_notes_is_built_without_them(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # So its years are cast as declared, as a release that marks a figure
    # revised or provisional builds as the one before it
    noted = ("2015 [r] [Note 5]", "2016 [p]", "2017\n[note 3]")
    years = tuple(
        Column(header=header, cells=year.cells)
        for header, year in zip(noted, YEARS, strict=True)
    )
    data = homes(form=form, columns=(CODES, NAMES, *years, NOTES))

    assert_frame_equal(_built(tmp_path=tmp_path, data=data, declared=WIDE), HOMES)


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    "declared",
    [pytest.param(WIDE, id="no unit said"), pytest.param(UNITS, id="its unit said")],
)
def test_a_period_whose_header_gives_its_unit_is_built_without_it(
    tmp_path: Path, form: WorkbookFormat, declared: Declaration
) -> None:
    # So its years are cast as declared, as a release that writes the unit, or
    # not, builds as the one before it, whether or not the source says it
    data = homes(form=form, columns=(CODES, NAMES, *UNIT_YEARS, NOTES))

    assert_frame_equal(_built(tmp_path=tmp_path, data=data, declared=declared), HOMES)


@pytest.mark.parametrize("form", FORMATS)
def test_a_period_whose_header_gives_a_footnote_is_built_without_it(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Where the source says no unit, whatever stands in round brackets after a
    # period is left out, as a footnote is
    noted = ("2015", "2016(3)", "2017 (provisional)")
    years = tuple(
        Column(header=header, cells=year.cells)
        for header, year in zip(noted, YEARS, strict=True)
    )
    data = homes(form=form, columns=(CODES, NAMES, *years, NOTES))

    assert_frame_equal(_built(tmp_path=tmp_path, data=data, declared=WIDE), HOMES)


@pytest.mark.parametrize("form", FORMATS)
def test_a_part_year_is_built_as_its_year_flagged_where_the_table_keeps_them(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # The homes' latest year headed as part of it only, as the Home Office
    # heads its latest calendar year until December's release gives it whole:
    # each of its figures flagged a part year, with the last quarter it
    # covers, cast as declared, and every other year whole, with none; and a
    # table that does not keep part years builds as before
    latest = 2017
    part = Column(header=f"{latest} (Q1 - Q3 only)", cells=YEARS[2].cells)
    data = homes(form=form, columns=(CODES, NAMES, *YEARS[:2], part, NOTES))
    in_part = pl.col("period") == latest

    assert_frame_equal(
        _built(tmp_path=tmp_path, data=data, declared=PART_YEARS),
        HOMES.with_columns(
            in_part.alias("part_year"),
            pl.when(in_part).then(pl.lit(3, dtype=pl.Int64)).alias("last_quarter"),
        ),
    )
    assert_frame_equal(_built(tmp_path=tmp_path, data=data, declared=WIDE), HOMES)


@pytest.mark.parametrize("form", FORMATS)
def test_a_period_headed_in_another_unit_than_its_source_says_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As its figures would mean something else
    other = f"2017 (thousand {HOMES_UNIT})"
    years = (*YEARS[:2], Column(header=other, cells=YEARS[2].cells))
    data = homes(form=form, columns=(CODES, NAMES, *years, NOTES))

    with pytest.raises(CleanError) as raised:
        _built(tmp_path=tmp_path, data=data, declared=UNITS)

    assert (
        f"the table's header has a period {other} in thousand {HOMES_UNIT}, where the"
        f" source says its figures are in {HOMES_UNIT}"
    ) in str(raised.value)


def _over_units(*, years: Sequence[Column], last: str) -> tuple[Column, ...]:
    # The homes, their years headed so, with a row of units below their
    # header, as the ONS writes one: each id column's, and each year's, in
    # round brackets, the last year's in the unit given
    year_units = (*(f"({HOMES_UNIT})" for _ in years[:-1]), f"({last})")
    units = ("(code)", "(name)", *year_units, "(text)")
    return tuple(
        Column(header=column.header, cells=(unit, *column.cells))
        for column, unit in zip((CODES, NAMES, *years, NOTES), units, strict=True)
    )


@pytest.mark.parametrize("form", FORMATS)
def test_a_table_of_periods_over_a_row_of_units_is_built_in_its_unit(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Each id column by its header and its unit, and each year's unit read
    # after it, as if its header cell gave it, so checked as the source says
    data = homes(form=form, columns=_over_units(years=YEARS, last=HOMES_UNIT))

    built = _built(tmp_path=tmp_path, data=data, declared=UNITS_ROW)

    assert_frame_equal(built, HOMES)


@pytest.mark.parametrize("form", FORMATS)
def test_a_period_over_another_unit_than_its_source_says_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    other = f"thousand {HOMES_UNIT}"
    data = homes(form=form, columns=_over_units(years=YEARS, last=other))

    with pytest.raises(CleanError) as raised:
        _built(tmp_path=tmp_path, data=data, declared=UNITS_ROW)

    assert (
        f"the table's header has a period 2017 ({other}) in {other}, where the"
        f" source says its figures are in {HOMES_UNIT}"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_whitespace_at_the_ends_of_a_text_cell_is_left_out_of_a_table_of_periods(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # In an id column's cells and a period's alike: the period cells' 1200 is
    # a number cast and [x] a marker made null, and a cell of whitespace alone
    # has no row, as an empty one has none; the id cells, of str columns, read
    # as they did untrimmed, as clean_table strips a str column's text anyway
    names = Column(
        header=NAMES.header, cells=("Fixtureland\xa0", "Fixture-on-Sea", "Fixture Vale")
    )
    codes = Column(
        header=CODES.header, cells=(" E99000001", "E99000002\t", "\xa0E99000003\n")
    )
    years = (
        Column(header=2015, cells=(" 1200 ", "\t[x]", " \t\r\n\xa0 ")),
        *YEARS[1:],
    )
    data = homes(form=form, columns=(codes, names, *years, NOTES))

    assert_frame_equal(_built(tmp_path=tmp_path, data=data, declared=WIDE), HOMES)


@pytest.mark.parametrize("form", FORMATS)
def test_a_period_column_added_gives_new_rows_not_a_failure(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As a release that adds a year, with no change to the declaration
    added = Column(header=ADDED_YEAR, cells=(1350, 660, 95))
    data = homes(form=form, columns=(CODES, NAMES, *YEARS, added, NOTES))

    built = _built(tmp_path=tmp_path, data=data, declared=WIDE)

    assert_frame_equal(built.filter(pl.col("period") != ADDED_YEAR), HOMES)
    assert built.filter(pl.col("period") == ADDED_YEAR).select(
        "area_code", "value"
    ).rows() == [
        ("E99000001", 1350),
        ("E99000002", 660),
        ("E99000003", 95),
    ]


@pytest.mark.parametrize("form", FORMATS)
def test_the_columns_after_the_periods_are_left_out_where_its_source_says(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # The change in the latest year and its percentage, before the notes, so
    # the table builds as it would without them
    data = homes(form=form, columns=(CODES, NAMES, *YEARS, *AFTER_YEARS, NOTES))
    declared = Declaration.model_validate(tomllib.loads(AFTER_SPREADSHEET))

    assert_frame_equal(_built(tmp_path=tmp_path, data=data, declared=declared), HOMES)


@pytest.mark.parametrize("form", FORMATS)
def test_the_columns_after_the_periods_are_left_out_before_each_unit_is_read(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # The percentage change's header gives (%) after it, which would fail as
    # another unit than the source says were it read as a period, as it is
    # where the source says no columns follow the years; left out first, the
    # years, each headed in the unit or none, build as they would alone
    data = homes(form=form, columns=(CODES, NAMES, *UNIT_YEARS, *AFTER_YEARS, NOTES))
    declared = Declaration.model_validate(tomllib.loads(AFTER_UNIT_SPREADSHEET))
    percentage = AFTER_YEARS[-1].header

    with pytest.raises(CleanError) as raised:
        _built(tmp_path=tmp_path, data=data, declared=UNITS)

    assert f"the table's header has a period {percentage} in %, where" in str(
        raised.value
    )
    assert_frame_equal(_built(tmp_path=tmp_path, data=data, declared=declared), HOMES)


@pytest.mark.parametrize("form", FORMATS)
def test_the_columns_before_the_periods_are_left_out_where_its_source_says(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # The latest year's figure again, its share and its change since the
    # first year, after the id columns, so the table builds as it would
    # without them
    data = homes(form=form, columns=(CODES, NAMES, *BEFORE_YEARS, *YEARS, NOTES))
    declared = Declaration.model_validate(tomllib.loads(BEFORE_SPREADSHEET))

    assert_frame_equal(_built(tmp_path=tmp_path, data=data, declared=declared), HOMES)


@pytest.mark.parametrize("form", FORMATS)
def test_the_columns_before_the_periods_are_left_out_before_each_unit_is_read(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # The percentage change's header gives (%) after it, which would fail as
    # another unit than the source says were it read as a period, as it is
    # where the source says no columns come before the years; left out first,
    # the years, each headed in the unit or none, build as they would alone
    data = homes(form=form, columns=(CODES, NAMES, *BEFORE_YEARS, *UNIT_YEARS, NOTES))
    declared = Declaration.model_validate(tomllib.loads(BEFORE_UNIT_SPREADSHEET))
    percentage = BEFORE_YEARS[-1].header

    with pytest.raises(CleanError) as raised:
        _built(tmp_path=tmp_path, data=data, declared=UNITS)

    assert f"the table's header has a period {percentage} in %, where" in str(
        raised.value
    )
    assert_frame_equal(_built(tmp_path=tmp_path, data=data, declared=declared), HOMES)


# The homes' table, its source saying how the columns before its years read
# and how the change after them starts
BEFORE_AND_AFTER = Declaration.model_validate(
    tomllib.loads(
        BEFORE_SPREADSHEET.replace(
            f'before_periods = "{BEFORE}"\n',
            f'before_periods = "{BEFORE}"\nafter_periods = "Change"\n',
            1,
        )
    )
)


@pytest.mark.parametrize("form", FORMATS)
def test_the_columns_before_and_after_the_periods_are_left_out_together(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Where its source says how those on each side read, so the table builds
    # as it would with neither
    data = homes(
        form=form, columns=(CODES, NAMES, *BEFORE_YEARS, *YEARS, CHANGE, NOTES)
    )

    assert_frame_equal(
        _built(tmp_path=tmp_path, data=data, declared=BEFORE_AND_AFTER), HOMES
    )


# The homes' table, its source saying the percentage change both follows its
# years and comes before them, so a start and a part fit one header
BOTH_FIT = Declaration.model_validate(
    tomllib.loads(
        BEFORE_SPREADSHEET.replace(
            f'before_periods = "{BEFORE}"\n',
            f'before_periods = "{BEFORE}"\nafter_periods = "Percentage change"\n',
            1,
        )
    )
)


@pytest.mark.parametrize("form", FORMATS)
def test_a_header_before_the_periods_that_a_start_fits_too_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # The columns after the periods are left out first, so the percentage
    # change before the years is taken for the first of them, and the years
    # after it fail, neither side read unseen
    data = homes(form=form, columns=(CODES, NAMES, *BEFORE_YEARS, *YEARS, NOTES))

    with pytest.raises(CleanError) as raised:
        _built(tmp_path=tmp_path, data=data, declared=BOTH_FIT)

    assert (
        f"the table's header has 2015 after {BEFORE_YEARS[-1].header}, the first"
        " column after its periods"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_a_header_after_the_periods_that_a_part_fits_too_is_left_out(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As the columns after the periods are left out first, so the columns
    # before them never see it, and the table builds as it would with neither
    data = homes(
        form=form,
        columns=(CODES, NAMES, *BEFORE_YEARS[:2], *YEARS, AFTER_YEARS[-1], NOTES),
    )

    assert_frame_equal(_built(tmp_path=tmp_path, data=data, declared=BOTH_FIT), HOMES)


@pytest.mark.parametrize("form", FORMATS)
def test_periods_of_a_second_kind_are_read_where_its_source_says_how(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Before the columns after the periods, which are left out, and the
    # notes, so the calendar years build as they would alone
    data = homes(
        form=form, columns=(CODES, NAMES, *YEARS, *YEARS_ENDING, *AFTER_YEARS, NOTES)
    )
    declared = Declaration.model_validate(
        tomllib.loads(
            MONTHS_SPREADSHEET.replace(
                "period_columns = true\n",
                f'period_columns = true\nafter_periods = "{AFTER}"\n',
                1,
            )
        )
    )

    built = _built(tmp_path=tmp_path, data=data, declared=declared)

    assert_frame_equal(built, HOMES_ENDING)
    assert_frame_equal(
        built.filter(~pl.col("month_named")).drop("period_month", "month_named"),
        HOMES,
    )


@pytest.mark.parametrize("form", FORMATS)
def test_a_period_of_a_second_kind_its_source_does_not_declare_fails_as_a_year(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As every header cell but the id columns is a period of the table's own
    # kind, the year ending in December among them
    data = homes(form=form, columns=(CODES, NAMES, *YEARS, YEARS_ENDING[1], NOTES))

    with pytest.raises(pl.exceptions.InvalidOperationError) as raised:
        _built(tmp_path=tmp_path, data=data, declared=WIDE)

    assert "conversion from `str` to `i64` failed in column 'period'" in str(
        raised.value
    )


@pytest.mark.parametrize("form", FORMATS)
def test_a_column_after_the_periods_its_source_does_not_declare_is_a_period(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As every header cell but the id columns is, so it fails as a year
    data = homes(form=form, columns=(CODES, NAMES, *YEARS, CHANGE, NOTES))

    with pytest.raises(pl.exceptions.InvalidOperationError) as raised:
        _built(tmp_path=tmp_path, data=data, declared=WIDE)

    assert "conversion from `str` to `i64` failed in column 'period'" in str(
        raised.value
    )


@pytest.mark.parametrize("form", FORMATS)
def test_a_column_before_the_periods_its_source_does_not_declare_is_a_period(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As every header cell but the id columns is, so it fails as a year
    data = homes(form=form, columns=(CODES, NAMES, EMPHASISED, *YEARS, NOTES))

    with pytest.raises(pl.exceptions.InvalidOperationError) as raised:
        _built(tmp_path=tmp_path, data=data, declared=WIDE)

    assert "conversion from `str` to `i64` failed in column 'period'" in str(
        raised.value
    )


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    "columns",
    [
        pytest.param((CODES, *YEARS, NOTES), id="missing"),
        pytest.param(
            (CODES, Column(header="Area Name", cells=NAMES.cells), *YEARS, NOTES),
            id="renamed",
        ),
    ],
)
def test_an_id_column_missing_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, columns: tuple[Column, ...]
) -> None:
    # As any declared column missing does, before a row is cast, though a
    # header cell renamed is read as a period until then
    with pytest.raises(CleanError) as raised:
        _built(tmp_path=tmp_path, data=homes(form=form, columns=columns), declared=WIDE)

    assert "Area name not in the table, so cannot be renamed" in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_a_month_whose_cell_gives_notes_is_built_without_them(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # So a release that marks a month revised or provisional, or gives it a
    # note, builds as the one before it, from a sheet known by its title; and
    # the month written in full reads by the same time_format
    cells = _periods(
        header="Time period",
        cells=("July 2026", "Aug 2026 [r]", "Sep 2026 [note 5]", "Oct 2026 [p]"),
    )
    data = workbook(form=form, sheets=[Sheet(name=NUMBERED, cells=cells)])

    built = _built(
        tmp_path=tmp_path,
        data=data,
        declared=Declaration.model_validate(tomllib.loads(PERIOD_SPREADSHEET)),
    )

    months = [date(2026, month, 1) for month in (7, 8, 9, 10)]
    assert_frame_equal(built, _monthly_prices(months=months, days=[None] * 4))


@pytest.mark.parametrize("form", FORMATS)
def test_a_month_written_as_a_date_among_months_written_as_text_is_built_as_one(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As the House Price Index's tables 3b and 5b write July and August 2025,
    # each a date cell of the month's first day, read by the same time_format
    cells = _periods(
        header="Time period",
        cells=("Jun 2025", date(2025, 7, 1), date(2025, 8, 1), "Sep 2025 [r]"),
    )
    data = workbook(form=form, sheets=[Sheet(name=NUMBERED, cells=cells)])

    built = _built(
        tmp_path=tmp_path,
        data=data,
        declared=Declaration.model_validate(tomllib.loads(PERIOD_SPREADSHEET)),
    )

    months = [date(2025, month, 1) for month in (6, 7, 8, 9)]
    assert_frame_equal(built, _monthly_prices(months=months, days=[None] * 4))


@pytest.mark.parametrize("form", FORMATS)
def test_a_month_written_as_a_date_on_another_day_is_built_as_it_with_its_day(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As the owners decided on 2026-12-31: the month the date falls in, so its
    # key is the month's whatever day a release writes it as, and the day kept
    # beside it as published, for a derived run to read
    days = (date(2025, 7, 15), date(2025, 9, 30))
    cells = _periods(
        header="Time period", cells=("Jun 2025", days[0], "Aug 2025", days[1])
    )
    data = workbook(form=form, sheets=[Sheet(name=NUMBERED, cells=cells)])

    built = _built(
        tmp_path=tmp_path,
        data=data,
        declared=Declaration.model_validate(tomllib.loads(PERIOD_SPREADSHEET)),
    )

    months = [date(2025, month, 1) for month in (6, 7, 8, 9)]
    assert_frame_equal(
        built,
        _monthly_prices(months=months, days=[None, days[0], None, days[1]]),
    )


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    "cell",
    [
        pytest.param("Jul 2025", id="a month in words"),
        pytest.param(date(2025, 7, 1), id="a month's first day"),
        pytest.param(date(2025, 7, 15), id="another day"),
    ],
)
def test_a_table_of_dated_periods_that_does_not_declare_their_days_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, cell: Value
) -> None:
    # On every build, a day or none, as the reader adds the column each time,
    # so a table that leaves it out fails its first build, not the first
    # release that writes a day
    assert DAY_COLUMN in PERIOD_SPREADSHEET
    text = PERIOD_SPREADSHEET.replace(DAY_COLUMN, "", 1)
    cells = _periods(
        header="Time period", cells=("Jun 2025", cell, "Aug 2025", "Sep 2025")
    )
    data = workbook(form=form, sheets=[Sheet(name=NUMBERED, cells=cells)])

    with pytest.raises(CleanError) as raised:
        _built(
            tmp_path=tmp_path,
            data=data,
            declared=Declaration.model_validate(tomllib.loads(text)),
        )

    assert UNDECLARED_DAY in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    "declared",
    [
        pytest.param(f'{DAY_COLUMN}time_format = "%d %b %Y"\n', id="not in ISO 8601"),
        pytest.param(
            DAY_COLUMN.replace('"date"', '"datetime"'), id="a column of datetimes"
        ),
        pytest.param(DAY_COLUMN.replace('"date"', '"str"'), id="a column of text"),
        pytest.param(f'{DAY_COLUMN}source_name = "Day"\n', id="from a header cell"),
        pytest.param(f'{DAY_COLUMN}nulls = ["[x]"]\n', id="given nulls"),
    ],
)
def test_a_table_that_declares_the_days_otherwise_than_written_fails_the_build(
    tmp_path: Path, form: WorkbookFormat, declared: str
) -> None:
    # On every build, as one that leaves them out does, though no cell gives a
    # day, so the table fails its first build, not the first release that
    # writes a day, which only then its cast or its other name would refuse
    assert DAY_COLUMN in PERIOD_SPREADSHEET
    text = PERIOD_SPREADSHEET.replace(DAY_COLUMN, declared, 1)
    cells = _periods(
        header="Time period",
        cells=("Jun 2025", date(2025, 7, 1), "Aug 2025", "Sep 2025"),
    )
    data = workbook(form=form, sheets=[Sheet(name=NUMBERED, cells=cells)])

    with pytest.raises(CleanError) as raised:
        _built(
            tmp_path=tmp_path,
            data=data,
            declared=Declaration.model_validate(tomllib.loads(text)),
        )

    assert UNDECLARED_DAY in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_a_year_whose_cell_gives_notes_is_built_without_them(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As DfT writes air traffic's years, cast as declared once they are left out
    cells = _periods(
        header="Year", cells=("1990 [Note 3]", "1994 [r] [Note 4]", "1995", "1996 [p]")
    )
    data = workbook(form=form, sheets=[Sheet(name=NUMBERED, cells=cells)])

    built = _built(
        tmp_path=tmp_path,
        data=data,
        declared=Declaration.model_validate(tomllib.loads(YEARLY_SPREADSHEET)),
    )

    years = pl.Series("year", [1990, 1994, 1995, 1996], dtype=pl.Int64)
    assert_frame_equal(built, _prices(period=years))


@pytest.mark.parametrize("form", FORMATS)
def test_months_in_capitals_are_built_above_their_source_line(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As the ONS's time series write them, 2006 JAN, read by %Y %b, the line
    # right below the rows not read as a row
    cells = {
        **_periods(
            header="Date", cells=("2025 DEC", "2026 JAN", "2026 FEB", "2026 MAR")
        ),
        "A8": "Source: synthetic data",
    }
    data = workbook(form=form, sheets=[Sheet(name=NUMBERED, cells=cells)])

    built = _built(
        tmp_path=tmp_path,
        data=data,
        declared=Declaration.model_validate(tomllib.loads(CAPITALS_SPREADSHEET)),
    )

    months = [date(2025, 12, 1), *(date(2026, month, 1) for month in (1, 2, 3))]
    assert_frame_equal(built, _monthly_prices(months=months, days=[None] * 4))


@pytest.mark.parametrize("form", FORMATS)
def test_periods_of_three_months_running_are_built_as_the_sheet_writes_them(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As the ONS's Labour Force Survey writes each under its series
    # identifiers' header, a note's number after a year left out, so a release
    # that numbers its notes otherwise builds as the one before it
    cells = _periods(
        header="Dataset identifier code",
        cells=("Oct-Dec 2010", "Nov-Jan 2011", "Dec-Feb 20111", "Jan-Mar 2011"),
    )
    data = workbook(form=form, sheets=[Sheet(name=NUMBERED, cells=cells)])

    built = _built(
        tmp_path=tmp_path,
        data=data,
        declared=Declaration.model_validate(tomllib.loads(ROLLING_SPREADSHEET)),
    )

    periods = ["Oct-Dec 2010", "Nov-Jan 2011", "Dec-Feb 2011", "Jan-Mar 2011"]
    assert_frame_equal(built, _prices(period=pl.Series("period", periods)))


@pytest.mark.parametrize("form", FORMATS)
def test_a_period_that_is_not_three_months_running_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As a row of notes run on below the periods would be
    cells = _periods(
        header="Dataset identifier code",
        cells=("Oct-Dec 2010", "Nov-Jan 2011", "Dec-Mar 2011", "Jan-Mar 2011"),
    )
    data = workbook(form=form, sheets=[Sheet(name=NUMBERED, cells=cells)])
    declared = Declaration.model_validate(tomllib.loads(ROLLING_SPREADSHEET))

    with pytest.raises(CleanError) as raised:
        _built(tmp_path=tmp_path, data=data, declared=declared)

    assert "and Dec-Mar 2011 is none" in str(raised.value)


def _quarters(*, cells: tuple[Value, ...]) -> dict[str, Value]:
    # Under a header whose cell over them is blank, beside a column blank
    # throughout, then the prices, above the enquiries line the ONS's
    # workforce jobs write in their last column right below their quarters
    rows: dict[str, Value] = {"C3": "Fixtureland"}
    for row, (quarter, price) in enumerate(zip(cells, PRICES, strict=True), start=4):
        rows[f"A{row}"] = quarter
        rows[f"C{row}"] = price
    return {**TITLED, **rows, f"C{4 + len(cells)}": "Synthetic enquiries"}


@pytest.mark.parametrize("form", FORMATS)
def test_quarters_are_built_as_the_dates_that_start_their_last_months(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Over a century's end, each mark kept where the table declares it and
    # each note's number left out, so a release that marks or notes a quarter
    # otherwise builds as the one before it; the enquiries line ends the rows
    cells = _quarters(cells=("Sep 98", "Dec 98 (r) 3", "Mar 99 (r)", "Jun 99 (p)"))
    data = workbook(form=form, sheets=[Sheet(name=NUMBERED, cells=cells)])
    text = QUARTER_SPREADSHEET.replace(
        'header = "A3"\n', 'header = "A3"\nfooter = "Synthetic enquiries"\n', 1
    )

    built = _built(
        tmp_path=tmp_path,
        data=data,
        declared=Declaration.model_validate(tomllib.loads(text)),
    )

    quarters = [date(1998, 9, 1), date(1998, 12, 1), date(1999, 3, 1), date(1999, 6, 1)]
    assert_frame_equal(
        built,
        _prices(period=pl.Series("quarter", quarters)).with_columns(
            pl.Series("marked_revised", [False, True, True, False]),
            pl.Series("marked_provisional", [False, False, False, True]),
        ),
    )


@pytest.mark.parametrize("form", FORMATS)
def test_a_quarter_that_does_not_follow_the_one_above_it_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As a release that drops one would give it
    cells = _quarters(cells=("Sep 98", "Dec 98", "Jun 99", "Sep 99"))
    data = workbook(form=form, sheets=[Sheet(name=NUMBERED, cells=cells)])
    text = QUARTER_SPREADSHEET.replace(
        'header = "A3"\n', 'header = "A3"\nfooter = "Synthetic enquiries"\n', 1
    )

    with pytest.raises(CleanError) as raised:
        _built(
            tmp_path=tmp_path,
            data=data,
            declared=Declaration.model_validate(tomllib.loads(text)),
        )

    assert "and Jun 99 follows Dec 98" in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_a_sheet_of_its_number_holding_another_table_fails_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As a release that numbers its sheets otherwise gives it, though its
    # header is the same
    cells = {
        **_periods(header="Time period", cells=("Jul 2026",) * 4),
        "A1": "Synthetic annual change in prices, by area",
    }
    data = workbook(form=form, sheets=[Sheet(name=NUMBERED, cells=cells)])

    with pytest.raises(CleanError) as raised:
        _built(
            tmp_path=tmp_path,
            data=data,
            declared=Declaration.model_validate(tomllib.loads(PERIOD_SPREADSHEET)),
        )

    assert (
        "sheet 1 is titled Synthetic annual change in prices, by area, in A1, where"
        " its title reads Synthetic prices, by area"
    ) in str(raised.value)


@pytest.mark.parametrize("form", FORMATS)
def test_rows_with_no_key_that_carry_nothing_are_passed_over_as_counted(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As DfT's port freight writes two rows of passenger cars with no port
    data = visits(form=form, cells={**CELLS, **NO_SITE}, merged=())
    declared = Declaration.model_validate(tomllib.loads(KEYLESS_SPREADSHEET))

    assert_frame_equal(_built(tmp_path=tmp_path, data=data, declared=declared), BUILT)


@pytest.mark.parametrize("form", FORMATS)
def test_a_source_that_counts_no_rows_with_no_key_reads_every_row_as_before(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Each built with its null key, for the validators to hold back
    data = visits(form=form, cells={**CELLS, **NO_SITE}, merged=())

    built = _built(tmp_path=tmp_path, data=data, declared=DECLARED)

    assert built.height == BUILT.height + KEYLESS
    assert built["site"].null_count() == KEYLESS


@pytest.mark.parametrize("form", FORMATS)
def test_subtotals_with_no_code_are_passed_over_before_periods_are_read(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As MHCLG's live table 122 leads its districts of each kind with their
    # sum: each row with no code passed over, as many as the source counts,
    # whatever it carries, so only the areas are read as a row for each period
    led = _led(columns=COLUMNS, subtotals=SUBTOTAL_CELLS)
    declared = Declaration.model_validate(tomllib.loads(SUBTOTALS_SPREADSHEET))

    built = _built(
        tmp_path=tmp_path, data=homes(form=form, columns=led), declared=declared
    )

    assert_frame_equal(built, HOMES)


@pytest.mark.parametrize("form", FORMATS)
def test_rows_another_declaration_reads_are_passed_over_before_periods_are_read(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As BUS08b's rows of a rate are, by their label, which another
    # declaration reads, so only the rest are read as a row for each period
    declared = Declaration.model_validate(tomllib.loads(ELSEWHERE_SPREADSHEET))

    built = _built(
        tmp_path=tmp_path, data=homes(form=form, columns=COLUMNS), declared=declared
    )

    assert_frame_equal(built, HOMES.filter(pl.col("area_name") == "Fixtureland"))


# The homes' regions, each a row of its own before its areas, the first
# two's and the third's, each region's cells by column, its figures its own
REGION_CELLS: tuple[tuple[Value | None, Value | None], ...] = (
    ("E99000010", "E99000020"),
    ("Fixture Region", "Other Region"),
    (1250, 40),
    (1300, "[x]"),
    (1955, None),
    (None, "[note 3]"),
)
# The homes by region, a row for each area or region and year, in the order
# the sheet reads, each with its region's code, a region's row with its own
IN_REGIONS = (
    pl.concat(
        [
            pl.DataFrame(
                {
                    "area_code": ["E99000010"] * 3,
                    "area_name": ["Fixture Region"] * 3,
                    "notes": [None] * 3,
                    "period": [2015, 2016, 2017],
                    "value": [1250, 1300, 1955],
                },
                schema=HOMES.schema,
            ),
            HOMES.head(6),
            pl.DataFrame(
                {
                    "area_code": ["E99000020"] * 2,
                    "area_name": ["Other Region"] * 2,
                    "notes": ["[note 3]"] * 2,
                    "period": [2015, 2016],
                    "value": [40, None],
                },
                schema=HOMES.schema,
            ),
            HOMES.tail(2),
        ]
    )
    .with_columns(pl.Series("group_name", ["E99000010"] * 9 + ["E99000020"] * 4))
    .select("area_code", "area_name", "group_name", "notes", "period", "value")
)


@pytest.mark.parametrize("form", FORMATS)
def test_each_row_is_built_with_its_group_before_periods_are_read(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As a table of districts puts each combined authority's row before its
    # districts: each row read with the group the row at or above it leads,
    # a region's row kept with its own, so each of its periods' rows is too
    led = _led(columns=COLUMNS, subtotals=REGION_CELLS)
    declared = Declaration.model_validate(tomllib.loads(GROUPED_SPREADSHEET))

    built = _built(
        tmp_path=tmp_path, data=homes(form=form, columns=led), declared=declared
    )

    assert_frame_equal(built, IN_REGIONS)


@pytest.mark.parametrize("form", FORMATS)
def test_a_group_row_another_declaration_reads_still_names_its_group(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As each row is read with its group before the rows another declaration
    # reads are passed over, so a table may read a group's rows without its
    # group row, or its group row without them
    led = _led(columns=COLUMNS, subtotals=REGION_CELLS)
    text = GROUPED_SPREADSHEET.replace(
        'group_named_by = "area_code"\n',
        'group_named_by = "area_code"\nrows_elsewhere_by = "area_name"\n'
        'rows_elsewhere = "Other Region"\n',
        1,
    ).replace(
        GROUPED_MAP, GROUPED_MAP.replace(' "Other Region" = "Other Region",', ""), 1
    )
    declared = Declaration.model_validate(tomllib.loads(text))

    built = _built(
        tmp_path=tmp_path, data=homes(form=form, columns=led), declared=declared
    )

    assert_frame_equal(built, IN_REGIONS.filter(pl.col("area_name") != "Other Region"))


@pytest.mark.parametrize("form", FORMATS)
def test_subtotals_are_passed_over_where_periods_of_a_second_kind_are_read(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Whether a period is of the second kind, which the key holds, is no cell
    # of the sheet's own rows, as the period is not, so each subtotal is found
    # by its code alone and the source's count of them checked
    led = _led(
        columns=(CODES, NAMES, *YEARS, *YEARS_ENDING, NOTES),
        subtotals=(*SUBTOTAL_CELLS[:-1], *ENDING_SUBTOTALS, SUBTOTAL_CELLS[-1]),
    )
    data = homes(form=form, columns=led)

    def declared(*, count: int) -> Declaration:
        text = MONTHS_SPREADSHEET.replace(
            "period_columns = true\n",
            f"period_columns = true\nkeyless_subtotals = {count}\n",
            1,
        )
        return Declaration.model_validate(tomllib.loads(text))

    built = _built(tmp_path=tmp_path, data=data, declared=declared(count=SUBTOTALS))
    with pytest.raises(CleanError) as raised:
        _built(tmp_path=tmp_path, data=data, declared=declared(count=SUBTOTALS + 1))

    assert_frame_equal(built, HOMES_ENDING)
    assert (
        f"params.keyless_subtotals is {SUBTOTALS + 1}, the rows of the table that"
        " have an empty cell in their key, each a subtotal of others, and"
        f" {SUBTOTALS} do"
    ) in str(raised.value)


def _led(
    *,
    columns: Sequence[Column],
    subtotals: Sequence[tuple[Value | None, Value | None]],
) -> tuple[Column, ...]:
    # The homes, the first two areas led by a subtotal with no code and the
    # third by another, each subtotal's cells by column
    return tuple(
        Column(
            header=column.header,
            cells=(first, *column.cells[:2], second, *column.cells[2:]),
        )
        for column, (first, second) in zip(columns, subtotals, strict=True)
    )


@pytest.mark.parametrize("form", FORMATS)
def test_figures_written_with_commas_are_built_as_the_numbers_they_are(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Where the source says a comma parts their thousands
    data = visits(form=form, cells={**CELLS, **COMMAED}, merged=())
    declared = Declaration.model_validate(tomllib.loads(COMMAS_SPREADSHEET))

    assert_frame_equal(_built(tmp_path=tmp_path, data=data, declared=declared), BUILT)


@pytest.mark.parametrize("form", FORMATS)
def test_a_wide_tables_revised_figures_are_built_beside_a_flag_of_their_mark(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # One flag a row, on the row of the period whose cell is marked
    data = homes(form=form, columns=(CODES, NAMES, *TEXT_YEARS, NOTES))
    declared = Declaration.model_validate(tomllib.loads(MARKED_SPREADSHEET))

    assert_frame_equal(
        _built(tmp_path=tmp_path, data=data, declared=declared),
        HOMES.with_columns(marked_revised=pl.Series(MARKED, dtype=pl.Boolean)),
    )


@pytest.mark.parametrize("form", FORMATS)
def test_a_wide_tables_period_headed_revised_is_built_with_each_figure_flagged(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As its header says the period is revised, beside the figure whose own
    # cell says it is
    data = homes(form=form, columns=(CODES, NAMES, *HEADED_YEARS, NOTES))
    declared = Declaration.model_validate(tomllib.loads(MARKED_SPREADSHEET))

    assert_frame_equal(
        _built(tmp_path=tmp_path, data=data, declared=declared),
        HOMES.with_columns(marked_revised=pl.Series(HEADED_MARKED, dtype=pl.Boolean)),
    )


@pytest.mark.parametrize("form", FORMATS)
def test_a_period_headed_revised_is_built_as_before_where_its_table_keeps_no_mark(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Its mark a note left out, as every other is, and no flag added, where the
    # table declares the column of neither mark
    years = (*YEARS[:2], Column(header="2017 [r]", cells=YEARS[2].cells))
    data = homes(form=form, columns=(CODES, NAMES, *years, NOTES))

    assert_frame_equal(_built(tmp_path=tmp_path, data=data, declared=WIDE), HOMES)


def _flagged(
    *, frame: pl.DataFrame, revised: Sequence[bool], provisional: Sequence[bool]
) -> pl.DataFrame:
    # Beside the columns of a period's marks, as a table that declares both
    return frame.with_columns(
        pl.Series("marked_revised", revised, dtype=pl.Boolean),
        pl.Series("marked_provisional", provisional, dtype=pl.Boolean),
    )


@pytest.mark.parametrize("form", FORMATS)
def test_a_wide_tables_periods_headed_with_marks_are_built_with_each_flagged(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Each figure of a year whose header gives the mark, in the column of each
    # mark the table declares, whatever note stands beside it, and every other
    # figure false, though its source says nothing of its figures' marks
    data = homes(form=form, columns=(CODES, NAMES, *MARKED_YEARS, NOTES))
    declared = Declaration.model_validate(tomllib.loads(FLAGGED_SPREADSHEET))

    assert_frame_equal(
        _built(tmp_path=tmp_path, data=data, declared=declared),
        _flagged(frame=HOMES, revised=HEADED_REVISED, provisional=HEADED_PROVISIONAL),
    )


@pytest.mark.parametrize("form", FORMATS)
def test_periods_headed_with_marks_over_a_row_of_units_are_built_with_each_flagged(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Each year's unit read before its header cell's notes, as 2017 [p] [r]
    # over (dwellings) reads 2017 (dwellings) [p] [r], so its unit is checked
    # as its source says and its marks kept as the table declares, as where
    # its header cell gives both
    data = homes(form=form, columns=_over_units(years=MARKED_YEARS, last=HOMES_UNIT))
    declared = Declaration.model_validate(tomllib.loads(FLAGGED_UNITS_ROW_SPREADSHEET))

    assert_frame_equal(
        _built(tmp_path=tmp_path, data=data, declared=declared),
        _flagged(frame=HOMES, revised=HEADED_REVISED, provisional=HEADED_PROVISIONAL),
    )


@pytest.mark.parametrize("form", FORMATS)
def test_a_release_that_marks_no_period_builds_each_marks_column_false(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # On every build, whether or not a release writes a mark, in a table of
    # period columns and in one of period cells
    wide = _built(
        tmp_path=tmp_path,
        data=homes(form=form, columns=COLUMNS),
        declared=Declaration.model_validate(tomllib.loads(FLAGGED_SPREADSHEET)),
    )
    cells = _periods(
        header="Time period", cells=("Jul 2026", "Aug 2026", "Sep 2026", "Oct 2026")
    )
    monthly = _built(
        tmp_path=tmp_path,
        data=workbook(form=form, sheets=[Sheet(name=NUMBERED, cells=cells)]),
        declared=Declaration.model_validate(tomllib.loads(FLAGGED_PERIOD_SPREADSHEET)),
    )

    for built in (wide, monthly):
        assert built["marked_revised"].to_list() == [False] * built.height
        assert built["marked_provisional"].to_list() == [False] * built.height


@pytest.mark.parametrize("form", FORMATS)
def test_a_figures_own_revision_mark_still_marks_it_beside_its_periods_marks(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As 16.2k reads it, where its source says its figures may carry it, the
    # provisional mark of its period's header in a column of its own
    years = (
        TEXT_YEARS[0],
        Column(header="2016 [p]", cells=TEXT_YEARS[1].cells),
        TEXT_YEARS[2],
    )
    data = homes(form=form, columns=(CODES, NAMES, *years, NOTES))
    declared = Declaration.model_validate(
        tomllib.loads(MARKED_SPREADSHEET + PROVISIONAL_FLAG)
    )

    assert_frame_equal(
        _built(tmp_path=tmp_path, data=data, declared=declared),
        _flagged(
            frame=HOMES,
            revised=MARKED,
            provisional=[False, True, False, False, True, False, True, False],
        ),
    )


@pytest.mark.parametrize("form", FORMATS)
def test_a_months_marks_are_built_in_the_columns_the_table_declares(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Each row's month as before, and its marks beside it, whatever note
    # stands beside them, so every figure of the month is marked
    cells = _periods(
        header="Time period",
        cells=("July 2026", "Aug 2026 [r]", "Sep 2026 [note 5]", "Oct 2026 [p]"),
    )
    data = workbook(form=form, sheets=[Sheet(name=NUMBERED, cells=cells)])

    built = _built(
        tmp_path=tmp_path,
        data=data,
        declared=Declaration.model_validate(tomllib.loads(FLAGGED_PERIOD_SPREADSHEET)),
    )

    months = [date(2026, month, 1) for month in (7, 8, 9, 10)]
    assert_frame_equal(
        built,
        _flagged(
            frame=_monthly_prices(months=months, days=[None] * 4),
            revised=[False, True, False, False],
            provisional=[False, False, False, True],
        ),
    )


@pytest.mark.parametrize(
    ("declared", "data", "failed"),
    [
        pytest.param(
            DECLARED,
            visits(form=FORMATS[0], cells={**CELLS, **COMMAED}, merged=()),
            "conversion from `str` to `i64` failed in column 'visits'",
            id="commas",
        ),
        pytest.param(
            WIDE,
            homes(
                form=FORMATS[0],
                columns=(
                    CODES,
                    NAMES,
                    YEARS[0],
                    Column(header=2016, cells=("1250 [r]", "..", "[c]")),
                    YEARS[2],
                    NOTES,
                ),
            ),
            "conversion from `str` to `i64` failed in column 'value'",
            id="a mark",
        ),
    ],
)
def test_figures_written_as_text_fail_the_build_where_the_source_does_not_say(
    tmp_path: Path, declared: Declaration, data: bytes, failed: str
) -> None:
    # As before, so a table that never writes them fails where one appears
    with pytest.raises(pl.exceptions.InvalidOperationError) as raised:
        _built(tmp_path=tmp_path, data=data, declared=declared)

    assert failed in str(raised.value)

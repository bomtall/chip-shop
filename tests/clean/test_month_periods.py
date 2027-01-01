import tomllib
from typing import TYPE_CHECKING

import pytest

from fryer.clean.error import CleanError
from fryer.clean.month_periods import month_periods
from fryer.clean.sheet_periods import period_rows
from fryer.core.declaration import Declaration
from fryer.core.sheet_layout import (
    MONTH_NAMED,
    PERIOD,
    PERIOD_MONTH,
    MonthPeriods,
    MonthWritten,
    month_periods_of,
)
from tests.clean.homes import (
    CODES,
    FIRST,
    NAMES,
    NOTES,
    ROWS,
    SECOND,
    THIRD,
    YEARS,
    YEARS_ENDING,
    Column,
    read_homes,
)
from tests.core.declarations import MONTHS_SPREADSHEET
from tests.core.workbooks import FORMATS

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from fryer.core.workbook import WorkbookFormat

DECLARED = Declaration.model_validate(tomllib.loads(MONTHS_SPREADSHEET))
# Each period of the table's own kind, read as before, with no month, as one
# of no second kind
OWN = [{**row, PERIOD_MONTH: None, MONTH_NAMED: "false"} for row in ROWS]
# Each year ending in a month, read as its year, its month beside it, and the
# empty cell no row
ENDING = [
    {**FIRST, PERIOD: "2016", "value": "1240", PERIOD_MONTH: "September"},
    {**FIRST, PERIOD: "2017", "value": "1300", PERIOD_MONTH: "December"},
    {**SECOND, PERIOD: "2016", "value": "[x]", PERIOD_MONTH: "September"},
    {**SECOND, PERIOD: "2017", "value": "655", PERIOD_MONTH: "December"},
    {**THIRD, PERIOD: "2017", "value": "[z]", PERIOD_MONTH: "December"},
]
NAMED = [{**row, MONTH_NAMED: "true"} for row in ENDING]
# Each month as its first three letters, as Asy_03 heads its stocks at the end
# of September after those at each December's end
SHORT = MonthPeriods(words="", month=MonthWritten.SHORT)


def _declared() -> MonthPeriods:
    assert DECLARED.source is not None
    periods = month_periods_of(source=DECLARED.source)
    assert periods is not None
    return periods


def _rows(
    *,
    tmp_path: Path,
    form: WorkbookFormat,
    columns: Sequence[Column],
    periods: MonthPeriods,
) -> list[dict[str, str | None]]:
    # Read as a row for each id and period first, as the build reads them, of
    # a source that says its figures carry no revision's mark
    table = DECLARED.table
    assert table is not None
    read = read_homes(tmp_path=tmp_path, form=form, columns=columns)
    rows = month_periods(
        raw=period_rows(table=table, raw=read, unit=None, marks=False),
        periods=periods,
    )
    return rows.collect().to_dicts()


def _in_sheet_order(
    *, rows: Sequence[dict[str, str | None]]
) -> list[dict[str, str | None]]:
    # The rows of each kind as the reader gives them, a row for each area's
    # period cells in turn, its own periods, then the second kind's after them
    return sorted(rows, key=lambda row: (str(row["Area code"]), row[MONTH_NAMED]))


def test_the_source_declares_a_year_ending_in_a_month_named_in_full() -> None:
    assert _declared() == MonthPeriods(words="Year ending ", month=MonthWritten.IN_FULL)


@pytest.mark.parametrize("form", FORMATS)
def test_each_year_ending_in_a_month_is_read_as_its_year_beside_its_month(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # Less its notes, as every period is, and the year ending in December
    # keyed apart from the calendar year it shares its year with, its figures
    # kept as both give them
    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=(CODES, NAMES, *YEARS, *YEARS_ENDING, NOTES),
        periods=_declared(),
    )

    assert rows == _in_sheet_order(rows=[*OWN, *NAMED])


@pytest.mark.parametrize("form", FORMATS)
def test_a_table_that_gives_none_of_the_second_kind_reads_its_own_as_before(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As the Home Office's December release may give its calendar years alone
    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=(CODES, NAMES, *YEARS, NOTES),
        periods=_declared(),
    )

    assert rows == OWN


@pytest.mark.parametrize("form", FORMATS)
def test_a_month_as_its_first_three_letters_is_read_where_its_source_says(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As Asy_03 heads its stocks at the end of September, Sep 2016, with no
    # words before the month
    columns = (
        Column(header="Sep 2016", cells=YEARS_ENDING[0].cells),
        Column(header="Dec 2017 [p]", cells=YEARS_ENDING[1].cells),
    )
    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=(CODES, NAMES, *YEARS, *columns, NOTES),
        periods=SHORT,
    )
    shortened = [{**row, PERIOD_MONTH: str(row[PERIOD_MONTH])[:3]} for row in NAMED]

    assert rows == _in_sheet_order(rows=[*OWN, *shortened])


@pytest.mark.parametrize("form", FORMATS)
@pytest.mark.parametrize(
    "header",
    [
        pytest.param("12 months to September 2016", id="other words"),
        pytest.param("Year ending Sep 2016", id="the month cut short"),
        pytest.param("Year ending september 2016", id="the month in lower case"),
        pytest.param("Year ending Septembre 2016", id="no month"),
        pytest.param("Year ending September 16", id="two digits of the year"),
        pytest.param("Year ending September 2016 Q3", id="more after the year"),
        pytest.param("Year ending September", id="no year"),
    ],
)
def test_a_period_headed_otherwise_is_left_for_its_cast(
    tmp_path: Path, form: WorkbookFormat, header: str
) -> None:
    # As a period of the table's own kind, so a year cast as i64 refuses it,
    # rather than read it as another month or year than it names
    rows = _rows(
        tmp_path=tmp_path,
        form=form,
        columns=(CODES, NAMES, *YEARS, Column(header=header, cells=(1, 2, 3)), NOTES),
        periods=_declared(),
    )

    assert [row[PERIOD] for row in rows if row["value"] == "1"] == [header]
    assert {row[MONTH_NAMED] for row in rows} == {"false"}
    assert {row[PERIOD_MONTH] for row in rows} == {None}


@pytest.mark.parametrize("form", FORMATS)
def test_two_periods_of_the_second_kind_in_one_year_fail_the_build(
    tmp_path: Path, form: WorkbookFormat
) -> None:
    # As they would share a key
    columns = (
        Column(header="Year ending June 2017", cells=(1, 2, 3)),
        Column(header="Year ending September 2017", cells=(4, 5, 6)),
    )

    with pytest.raises(CleanError) as raised:
        _rows(
            tmp_path=tmp_path,
            form=form,
            columns=(CODES, NAMES, *YEARS, *columns, *YEARS_ENDING, NOTES),
            periods=_declared(),
        )

    assert (
        "the table's header names more than one period of the second kind in a"
        " year, which would share a key: 2017 from Year ending December 2017,"
        " Year ending June 2017, Year ending September 2017"
    ) in str(raised.value)

import tomllib
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.clean.error import CleanError
from fryer.clean.period_cells import period_cells
from fryer.core.declaration import Declaration
from fryer.core.sheet_layout import PUBLISHED_DAY
from tests.core.declarations import (
    CAPITALS_SPREADSHEET,
    PERIOD_SPREADSHEET,
    YEARLY_SPREADSHEET,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fryer.core.declaration import Table

PRICES = "Fixtureland"


def _table(*, text: str) -> Table:
    table = Declaration.model_validate(tomllib.loads(text)).table
    assert table is not None
    return table


def _frame(
    *, text: str, column: str, header: str, cells: Sequence[str | None]
) -> pl.DataFrame:
    # A table as the reader gives it, its prices beside its periods
    raw = pl.LazyFrame(
        {header: list(cells), PRICES: ["1"] * len(cells)},
        schema={header: pl.String, PRICES: pl.String},
    )
    read = period_cells(table=_table(text=text), raw=raw, column=column).collect()
    assert read[PRICES].to_list() == ["1"] * len(cells)
    return read


def _read(
    *, text: str, column: str, header: str, cells: Sequence[str | None]
) -> list[str | None]:
    return _frame(text=text, column=column, header=header, cells=cells)[
        header
    ].to_list()


def test_a_month_is_read_less_the_notes_after_it() -> None:
    # A month revised, provisional or given a note is the month a release
    # gave before it was marked; an empty cell stays empty
    read = _read(
        text=PERIOD_SPREADSHEET,
        column="month",
        header="Time period",
        cells=["Jul 2026", "Aug 2026 [r]", "Sep 2026 [note 5]", "Oct 2026 [p]", None],
    )

    assert read == ["Jul 2026", "Aug 2026", "Sep 2026", "Oct 2026", None]


def test_a_month_named_in_full_or_in_capitals_is_named_as_b_writes_it() -> None:
    # So one time_format reads a table that writes June and July in full
    read = _read(
        text=PERIOD_SPREADSHEET,
        column="month",
        header="Time period",
        cells=["May 2023", "June 2023", "July 2023 [r]", "SEPTEMBER 2023", "dec 2023"],
    )

    assert read == ["May 2023", "Jun 2023", "Jul 2023", "Sep 2023", "Dec 2023"]


def test_a_month_written_as_the_ons_time_series_write_one_is_named_so_too() -> None:
    read = _read(
        text=CAPITALS_SPREADSHEET,
        column="month",
        header="Date",
        cells=["2006 JAN", "2006 MAY", "2006 DEC"],
    )

    assert read == ["2006 Jan", "2006 May", "2006 Dec"]


def test_a_year_is_read_less_the_notes_after_it() -> None:
    # As air traffic's years are written, a revision mark beside a note
    read = _read(
        text=YEARLY_SPREADSHEET,
        column="year",
        header="Year",
        cells=["1990 [Note 3]", "1994 [r] [Note 4]", "1995"],
    )

    assert read == ["1990", "1994", "1995"]


def test_a_month_written_as_a_date_is_written_as_its_time_format_writes_it() -> None:
    # As the reader writes a date cell, so a table that writes a month or two
    # as dates among months written as text reads by one time_format
    read = _frame(
        text=PERIOD_SPREADSHEET,
        column="month",
        header="Time period",
        cells=["Jun 2025", "2025-07-01", "2025-08-01", "Sep 2025 [r]", None],
    )

    assert read["Time period"].to_list() == [
        "Jun 2025",
        "Jul 2025",
        "Aug 2025",
        "Sep 2025",
        None,
    ]
    # Each the first day of its month, which the month gives, so none is kept
    assert read[PUBLISHED_DAY].to_list() == [None] * 5


def test_a_month_written_as_a_date_is_written_by_the_declared_time_format() -> None:
    read = _read(
        text=CAPITALS_SPREADSHEET,
        column="month",
        header="Date",
        cells=["2025 JUN", "2025-07-01"],
    )

    assert read == ["2025 Jun", "2025 Jul"]


@pytest.mark.parametrize(
    ("cell", "period"),
    [
        pytest.param("2025-07-15", "Jul 2025", id="the middle of a month"),
        pytest.param("2025-07-31", "Jul 2025", id="the last day of a month"),
        pytest.param("2025-08-02", "Aug 2025", id="the second day of a month"),
        pytest.param("2025-07-15 [r]", "Jul 2025", id="a day given a note"),
    ],
)
def test_a_date_on_another_day_than_its_months_first_is_read_as_its_month(
    cell: str, period: str
) -> None:
    # As the owners decided on 2026-12-31: the month it falls in, so its key
    # is the month's, whatever day a release writes it as, and its day kept
    # beside it as published, for a derived run to read
    read = _frame(
        text=PERIOD_SPREADSHEET,
        column="month",
        header="Time period",
        cells=["Jun 2025", cell],
    )

    assert read["Time period"].to_list() == ["Jun 2025", period]
    assert read[PUBLISHED_DAY].to_list() == [None, cell.removesuffix(" [r]")]


def test_a_date_on_another_day_is_written_by_the_declared_time_format() -> None:
    read = _frame(
        text=CAPITALS_SPREADSHEET,
        column="month",
        header="Date",
        cells=["2025 JUN", "2025-07-15"],
    )

    assert read["Date"].to_list() == ["2025 Jun", "2025 Jul"]
    assert read[PUBLISHED_DAY].to_list() == [None, "2025-07-15"]


def test_a_date_is_written_at_midnight_where_the_time_format_gives_a_time() -> None:
    # As the cast writes a date back, so it reads it as the same date
    old = 'time_format = "%b %Y"\n'
    assert old in PERIOD_SPREADSHEET
    text = PERIOD_SPREADSHEET.replace(old, 'time_format = "%Y-%m-%d %H:%M"\n', 1)

    read = _frame(text=text, column="month", header="Time period", cells=["2025-07-01"])

    assert read["Time period"].to_list() == ["2025-07-01 00:00"]
    assert read[PUBLISHED_DAY].to_list() == [None]


def test_a_date_in_a_column_of_years_keeps_its_day_unless_the_years_first() -> None:
    # Written by %Y, 2025-07-01 reads back as 2025-01-01, another date, so it
    # is of the year 2025, and its day is kept
    old = 'time_format = "%b %Y"\n'
    assert old in PERIOD_SPREADSHEET
    text = PERIOD_SPREADSHEET.replace(old, 'time_format = "%Y"\n', 1)

    read = _frame(
        text=text,
        column="month",
        header="Time period",
        cells=["2025-01-01", "2026-07-01"],
    )

    assert read["Time period"].to_list() == ["2025", "2026"]
    assert read[PUBLISHED_DAY].to_list() == [None, "2026-07-01"]


def test_a_date_in_a_column_of_datetimes_is_left_for_the_cast_to_refuse() -> None:
    # A row's period is a date; a column of times is read only as declared
    old = 'dtype = "date"\nsource_name = "Time period"\ntime_format = "%b %Y"\n'
    assert old in PERIOD_SPREADSHEET
    text = PERIOD_SPREADSHEET.replace(
        old,
        'dtype = "datetime"\nsource_name = "Time period"\n'
        'time_format = "%Y-%m-%d %H:%M"\n',
        1,
    )

    read = _frame(text=text, column="month", header="Time period", cells=["2025-07-01"])

    assert read["Time period"].to_list() == ["2025-07-01"]
    assert PUBLISHED_DAY not in read.columns


def test_a_date_in_a_column_of_no_dates_is_left_for_the_cast_to_refuse() -> None:
    # A column of years is cast as integers, which a date is not
    read = _frame(
        text=YEARLY_SPREADSHEET,
        column="year",
        header="Year",
        cells=["2024", "2025-01-01"],
    )

    assert read["Year"].to_list() == ["2024", "2025-01-01"]
    assert PUBLISHED_DAY not in read.columns


def test_a_date_in_a_column_of_iso_dates_is_left_as_its_cast_reads_it() -> None:
    old = 'time_format = "%b %Y"\n'
    assert old in PERIOD_SPREADSHEET
    text = PERIOD_SPREADSHEET.replace(old, "", 1)

    read = _frame(text=text, column="month", header="Time period", cells=["2025-07-15"])

    # The day itself, so none is kept beside it
    assert read["Time period"].to_list() == ["2025-07-15"]
    assert PUBLISHED_DAY not in read.columns


@pytest.mark.parametrize(
    "cell",
    [
        pytest.param("Q1 2020", id="a quarter"),
        pytest.param("2024-25", id="a financial year"),
        pytest.param("Sept 2023", id="no month's name"),
        pytest.param("Mar-2020", id="a month joined to its year"),
        pytest.param("2023  June", id="two spaces"),
        pytest.param("20250701", id="a date written otherwise than the reader writes"),
        pytest.param("2025-07-01T00:00:00", id="a date and time"),
    ],
)
def test_any_other_text_is_left_for_the_cast_to_read_or_refuse(cell: str) -> None:
    read = _frame(
        text=PERIOD_SPREADSHEET, column="month", header="Time period", cells=[cell]
    )

    assert read["Time period"].to_list() == [cell.replace("June", "Jun")]
    assert read[PUBLISHED_DAY].to_list() == [None]


def test_a_column_of_periods_is_read_by_whichever_name_its_header_has() -> None:
    old = 'source_name = "Time period"\n'
    assert old in PERIOD_SPREADSHEET
    text = PERIOD_SPREADSHEET.replace(old, f'{old}also_named = ["Month"]\n', 1)

    read = _read(text=text, column="month", header="Month", cells=["June 2026 [r]"])

    assert read == ["Jun 2026"]


def test_a_header_cell_of_the_name_of_the_column_of_days_fails_the_build() -> None:
    # It would be read in place of the days the reader adds, and lost
    raw = pl.LazyFrame(
        {"Time period": ["Jul 2025"], PUBLISHED_DAY: ["2025-07-15"]},
        schema={"Time period": pl.String, PUBLISHED_DAY: pl.String},
    )

    with pytest.raises(CleanError) as raised:
        period_cells(table=_table(text=PERIOD_SPREADSHEET), raw=raw, column="month")

    assert (
        "the table's header has published_day, the name of the column"
        " params.period_cells adds beside month"
    ) in str(raised.value)


def test_a_column_of_periods_the_header_lacks_is_left_for_the_cleaning() -> None:
    # Which refuses it, as it does any declared column missing
    read = _read(
        text=PERIOD_SPREADSHEET, column="month", header="Period", cells=["June 2026"]
    )

    assert read == ["June 2026"]


@pytest.mark.parametrize(
    ("cell", "expected"),
    [
        pytest.param(
            "Aug 2026 [r",
            "column Time period has a period Aug 2026 [r whose square brackets are"
            " not notes after it",
            id="a note left open",
        ),
        pytest.param(
            "[r] [note 5]",
            "column Time period has a period [r] [note 5] of notes alone",
            id="notes alone",
        ),
    ],
)
def test_a_cell_whose_brackets_are_not_notes_after_its_period_fails_the_build(
    cell: str, expected: str
) -> None:
    # Refused as a period's header cell is, so no part of a month is lost
    with pytest.raises(CleanError) as raised:
        _read(
            text=PERIOD_SPREADSHEET,
            column="month",
            header="Time period",
            cells=["Jul 2026", cell],
        )

    assert expected in str(raised.value)

import tomllib
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.clean.error import CleanError
from fryer.clean.rolling_periods import rolling_periods
from fryer.core.declaration import Declaration
from tests.core.declarations import ROLLING_SPREADSHEET

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fryer.core.declaration import Table

HEADER = "Dataset identifier code"
PRICES = "Fixtureland"


def _table(*, text: str) -> Table:
    table = Declaration.model_validate(tomllib.loads(text)).table
    assert table is not None
    return table


def _read(*, cells: Sequence[str | None], header: str = HEADER) -> pl.DataFrame:
    # A table as the reader gives it, its prices beside its periods
    raw = pl.LazyFrame(
        {header: list(cells), PRICES: ["1"] * len(cells)},
        schema={header: pl.String, PRICES: pl.String},
    )
    table = _table(text=ROLLING_SPREADSHEET)
    read = rolling_periods(table=table, raw=raw, column="period").collect()
    assert read[PRICES].to_list() == ["1"] * len(cells)
    return read


def test_a_period_of_three_months_running_is_kept_as_the_sheet_writes_it() -> None:
    # Over a year's end too, named by its last month's year; an empty cell
    # stays empty, and the period below it follows the one above it
    cells = ["Oct-Dec 2025", "Nov-Jan 2026", None, "Dec-Feb 2026", "Jan-Mar 2026"]

    assert _read(cells=cells)[HEADER].to_list() == cells


def test_a_notes_number_after_a_periods_year_is_left_out() -> None:
    # As the ONS writes note 1 after the first period it applies to, so a
    # release that numbers its notes otherwise gives the same period
    cells = ["May-Jul 2011", "Jun-Aug 20111", "Jul-Sep 20113", "Aug-Oct 201112"]

    assert _read(cells=cells)[HEADER].to_list() == [
        "May-Jul 2011",
        "Jun-Aug 2011",
        "Jul-Sep 2011",
        "Aug-Oct 2011",
    ]


def test_a_period_is_read_by_whichever_name_its_column_has() -> None:
    old = 'source_name = "Dataset identifier code"\n'
    assert old in ROLLING_SPREADSHEET
    text = ROLLING_SPREADSHEET.replace(old, f'{old}also_named = ["Period"]\n', 1)
    raw = pl.LazyFrame({"Period": ["Jun-Aug 20111"]}, schema={"Period": pl.String})

    read = rolling_periods(table=_table(text=text), raw=raw, column="period")

    assert read.collect()["Period"].to_list() == ["Jun-Aug 2011"]


def test_a_column_the_header_lacks_is_left_for_the_cleaning_to_refuse() -> None:
    # As it refuses any declared column missing
    raw = pl.LazyFrame({PRICES: ["1"]}, schema={PRICES: pl.String})

    read = rolling_periods(
        table=_table(text=ROLLING_SPREADSHEET), raw=raw, column="period"
    )

    assert read.collect().to_dict(as_series=False) == {PRICES: ["1"]}


@pytest.mark.parametrize(
    "cell",
    [
        pytest.param("Jan-Apr 1971", id="four months"),
        pytest.param("Jan-Feb 1971", id="two months"),
        pytest.param("Mar-Jan 1971", id="backwards"),
        pytest.param("Jan-Jan 1971", id="one month"),
        pytest.param("JAN-MAR 1971", id="in capitals"),
        pytest.param("January-March 1971", id="in full"),
        pytest.param("Jan\u2013Mar 1971", id="an en dash"),
        pytest.param("Jan - Mar 1971", id="spaced"),
        pytest.param("Jan-Mar1971", id="no space"),
        pytest.param("Jan 1971", id="a month"),
        pytest.param("1971 Q1", id="a quarter"),
        pytest.param("Jan-Mar 71", id="two digits"),
        pytest.param("Jan-Mar 197", id="three digits"),
        pytest.param("Jan-Mar 197a", id="a letter in its year"),
        pytest.param("Jan-Mar ١٩٧١", id="digits of another script"),
        pytest.param("Jan-Mar 1971 1", id="a spaced note"),
        pytest.param("Jan-Mar 1971a", id="a letter after it"),
        pytest.param("Jan-Mar 1971 [r]", id="a mark"),
        pytest.param("Note: Jan-Mar 1971", id="a note"),
    ],
)
def test_a_cell_of_another_form_fails_the_build(cell: str) -> None:
    # So a row that is no period, or a period written otherwise, is not kept
    # as one; the first cell refused is the first on the sheet
    with pytest.raises(CleanError) as raised:
        _read(cells=["Jan-Mar 1971", cell, "Jan 1972"])

    assert (
        f"params.rolling_periods reads column {HEADER} as periods of three months"
        f" running, as Jan-Mar 1971, and {cell} is none"
    ) in str(raised.value)


@pytest.mark.parametrize(
    ("cells", "refused"),
    [
        pytest.param(
            ["Oct-Dec 2025", "Nov-Jan 2025", "Dec-Feb 2025", "Jan-Mar 2026"],
            "Nov-Jan 2025 follows Oct-Dec 2025",
            id="a year end under its first month's year",
        ),
        pytest.param(
            ["Sep-Nov 2025", "Oct-Dec 2025", "Dec-Feb 2026", "Jan-Mar 2026"],
            "Dec-Feb 2026 follows Oct-Dec 2025",
            id="a period dropped",
        ),
        pytest.param(
            ["Oct-Dec 2025", "Nov-Jan 2026", "Nov-Jan 2026", "Dec-Feb 2026"],
            "Nov-Jan 2026 follows Nov-Jan 2026",
            id="a period repeated",
        ),
        pytest.param(
            ["Nov-Jan 2026", "Oct-Dec 2025", "Sep-Nov 2025"],
            "Oct-Dec 2025 follows Nov-Jan 2026",
            id="newest first",
        ),
        pytest.param(
            ["Apr-Jun 2011", "May-Jul 2011", "Jun-Aug 1112", "Jul-Sep 2011"],
            "Jun-Aug 1112 follows May-Jul 2011",
            id="a short year run on to a note's number",
        ),
    ],
)
def test_periods_that_do_not_run_a_month_apart_fail_the_build(
    cells: list[str], refused: str
) -> None:
    # Each ends in the month after the one above it, so a release that moves
    # a period to another key, or drops or repeats one, is not read unseen
    with pytest.raises(CleanError) as raised:
        _read(cells=cells)

    assert (
        f"params.rolling_periods reads column {HEADER} as periods of three months"
        f" running a month apart, oldest first, and {refused}: a period dropped"
        " or repeated, or one whose year is not its last month's"
    ) in str(raised.value)


def test_a_period_is_judged_against_the_one_above_it_as_the_sheet_writes_each() -> None:
    # Its note's number and all, so the refusal names the cells as written
    with pytest.raises(CleanError) as raised:
        _read(cells=["May-Jul 2011", "Jun-Aug 20111", "Aug-Oct 2011"])

    assert "and Aug-Oct 2011 follows Jun-Aug 20111" in str(raised.value)

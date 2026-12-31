import tomllib
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.clean.error import CleanError
from fryer.clean.figure_cells import figure_cells
from fryer.core.declaration import Declaration
from tests.core.declarations import COMMAS_SPREADSHEET, MARKED_SPREADSHEET

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fryer.core.declaration import Table

# The visits as the reader gives them, a site's name with a comma in it, and
# a count and a share of each text as a test says
SITE = "Fixtureland, North Museum"
VISITS = "Visits [note 1]"
SHARE = "Share of total"
# The homes once read as a row a period, each value as a test says, beside
# whether its period's header cell gives the revision's mark, as period_rows
# writes it: none but where a test says
AREA = {"Area code": "E99000001", "Area name": "Fixtureland", "Notes": None}
UNMARKED_HEADERS = ("false", "false")
# What the refusal of each says
COMMAS = "its commas do not each part the thousands of its figure"
MARKS = "its square brackets are not the revision's mark, [r], once after"
UNMARKED = "it gives a mark in square brackets, which the table does not say"


def _table(*, text: str) -> Table:
    table = Declaration.model_validate(tomllib.loads(text)).table
    assert table is not None
    return table


def _visits(
    *, visits: Sequence[str | None], shares: Sequence[str | None]
) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "Site": [SITE] * len(visits),
            "Month": [f"2024-{month:02}-01" for month in range(1, len(visits) + 1)],
            VISITS: list(visits),
            SHARE: list(shares),
        },
        schema=dict.fromkeys(("Site", "Month", VISITS, SHARE), pl.String),
    )


def _homes(*, values: Sequence[str], headed: Sequence[str]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            **{name: [text] * len(values) for name, text in AREA.items()},
            "period": [str(2015 + at) for at in range(len(values))],
            "value": list(values),
            "marked_revised": list(headed),
        },
        schema=dict.fromkeys((*AREA, "period", "value", "marked_revised"), pl.String),
    )


def _commas(
    *, visits: Sequence[str | None], shares: Sequence[str | None]
) -> pl.DataFrame:
    return figure_cells(
        table=_table(text=COMMAS_SPREADSHEET),
        raw=_visits(visits=visits, shares=shares),
        commas=True,
        marks=False,
    ).collect()


def _marked(
    *, values: Sequence[str], commas: bool, headed: Sequence[str]
) -> pl.DataFrame:
    return figure_cells(
        table=_table(text=MARKED_SPREADSHEET),
        raw=_homes(values=values, headed=headed),
        commas=commas,
        marks=True,
    ).collect()


@pytest.mark.parametrize(
    ("written", "read"),
    [
        pytest.param("5,566", "5566", id="thousands"),
        pytest.param("1,234,567", "1234567", id="millions"),
        pytest.param("-1,234", "-1234", id="below 0"),
        pytest.param("12,345.678", "12345.678", id="a fraction"),
        pytest.param("999", "999", id="no thousands"),
        pytest.param("0", "0", id="none"),
        pytest.param("1200.5", "1200.5", id="no comma"),
    ],
)
def test_each_figure_is_read_less_the_commas_parting_its_thousands(
    written: str, read: str
) -> None:
    # In every column the table declares a number outside its key, a count
    # and a share alike
    built = _commas(visits=[written, "7"], shares=["0.5", written])

    assert built[VISITS].to_list() == [read, "7"]
    assert built[SHARE].to_list() == ["0.5", read]


def test_a_column_of_the_key_or_a_null_is_read_as_written() -> None:
    # A site's name with a comma in it is no figure
    built = _commas(visits=["5,566", "[x]", None], shares=["..", "0.5", None])

    assert built["Site"].to_list() == [SITE] * 3
    # A null each column declares, left for clean_table to make null
    assert built[VISITS].to_list() == ["5566", "[x]", None]
    assert built[SHARE].to_list() == ["..", "0.5", None]


@pytest.mark.parametrize(
    "written",
    [
        pytest.param("55,66", id="two digits after the comma"),
        pytest.param("5,5660", id="four digits after the comma"),
        pytest.param("5566,000,00", id="four before and two after"),
        pytest.param(",566", id="no digit before the comma"),
        pytest.param("566,", id="no digit after the comma"),
        pytest.param("5,,566", id="two commas together"),
        pytest.param("0,566", id="a fraction after 0"),
        pytest.param("-,566", id="a minus alone before the comma"),
        pytest.param("5,566.", id="a point with no fraction"),
        pytest.param("5.566,5", id="a comma in the fraction"),
        pytest.param("5,566.5,5", id="a comma after the point"),
        pytest.param("5, 566", id="a space after the comma"),
        pytest.param("1,72O", id="a letter for a digit"),
        pytest.param("5,566a", id="a letter after the figure"),
        pytest.param("+5,566", id="a plus"),
    ],
)
def test_a_comma_that_does_not_part_thousands_fails_the_build(written: str) -> None:
    # Rather than give a number the source did not write
    with pytest.raises(CleanError) as raised:
        _commas(visits=["7", written], shares=[None, None])

    # Named by its column, as a table not of period columns is found so
    assert f"column {VISITS} has {written}: {COMMAS}" in str(raised.value)


@pytest.mark.parametrize("written", ["5,566 [r]", "208 [r]", "[c]"])
def test_a_mark_where_the_table_says_its_figures_carry_none_fails_the_build(
    written: str,
) -> None:
    # As a mark, whether or not the figure has a comma to read
    with pytest.raises(CleanError) as raised:
        _commas(visits=["7", written], shares=[None, None])

    assert f"column {VISITS} has {written}: {UNMARKED}" in str(raised.value)


def test_the_first_figure_of_a_column_refused_is_its_first_on_the_sheet() -> None:
    with pytest.raises(CleanError) as raised:
        _commas(visits=["7", "55,66", "5,5660"], shares=[None, None, None])

    assert "has 55,66:" in str(raised.value)


@pytest.mark.parametrize(
    ("written", "read", "marked"),
    [
        pytest.param("51,995 [r]", "51995", True, id="revised"),
        pytest.param("1,200", "1200", False, id="unmarked"),
        pytest.param("655", "655", False, id="no thousands"),
        pytest.param("[x]", "[x]", False, id="a null"),
        pytest.param("[c] [r]", "[c]", True, id="a null revised"),
    ],
)
def test_a_figure_marked_revised_is_read_as_the_figure_beside_its_flag(
    written: str, read: str, *, marked: bool
) -> None:
    # One flag a row, beside the value, for clean_table to cast, true where
    # the cell carried the mark; a null the value declares is left for
    # clean_table to make null, its flag kept
    built = _marked(values=["1,300", written], commas=True, headed=UNMARKED_HEADERS)

    assert built["value"].to_list() == ["1300", read]
    assert built["marked_revised"].to_list() == ["false", str(marked).lower()]
    assert built.columns == [*AREA, "period", "value", "marked_revised"]


def test_a_mark_is_read_apart_from_commas_not_declared() -> None:
    # Whose cast refuses the figure's comma, as a table that never writes one
    # fails where one appears
    built = _marked(
        values=["51,995 [r]", "1200 [r]"], commas=False, headed=UNMARKED_HEADERS
    )

    assert built["value"].to_list() == ["51,995", "1200"]
    assert built["marked_revised"].to_list() == ["true", "true"]


@pytest.mark.parametrize(
    ("written", "read"),
    [
        pytest.param("51,995 [r]", "51995", id="revised"),
        pytest.param("1,200", "1200", id="unmarked"),
        pytest.param("[x]", "[x]", id="a null"),
    ],
)
def test_a_figure_of_a_period_whose_header_is_marked_stays_marked(
    written: str, read: str
) -> None:
    # Marked by its period's header, as period_rows read it, whether or not
    # its own cell is marked too; the flag of a period whose header is not
    # marked is its cell's
    built = _marked(
        values=["1,300", written, "655"], commas=True, headed=["false", "true", "false"]
    )

    assert built["value"].to_list() == ["1300", read, "655"]
    assert built["marked_revised"].to_list() == ["false", "true", "false"]


@pytest.mark.parametrize(
    "written",
    [
        pytest.param("51,995 [p]", id="another mark"),
        pytest.param("51,995 [R]", id="the mark in capitals"),
        pytest.param("51,995 []", id="an empty mark"),
        pytest.param("51,995 [r] [r]", id="the mark twice"),
        pytest.param("51,995 [r] [note 3]", id="a note after the mark"),
        pytest.param("[r] 51,995", id="the mark before the figure"),
        pytest.param("51,995[r]", id="no space before the mark"),
        pytest.param("51,995 [r", id="the mark left open"),
        pytest.param("51,995 r]", id="the mark never opened"),
        pytest.param("[r]", id="the mark alone"),
    ],
)
def test_square_brackets_that_are_not_the_mark_after_a_figure_fail_the_build(
    written: str,
) -> None:
    with pytest.raises(CleanError) as raised:
        _marked(values=["1,300", written], commas=True, headed=UNMARKED_HEADERS)

    # Named by its period too, by which its cell is found on the sheet
    assert f"column value has {written} in period 2016: {MARKS}" in str(raised.value)

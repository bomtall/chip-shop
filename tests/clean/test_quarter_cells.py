import tomllib
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.clean.error import CleanError
from fryer.clean.quarter_cells import quarter_cells
from fryer.core.declaration import Declaration
from fryer.core.quarter_cells import QuarterCells
from tests.core.declarations import (
    MARKED_FLAG,
    PROVISIONAL_FLAG,
    QUARTER_SPREADSHEET,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fryer.core.declaration import Table

HEADER = "quarter"
PRICES = "Fixtureland"
# Quarters from 1998, as QUARTER_SPREADSHEET gives them
FROM_1998 = QuarterCells(column=HEADER, first_year=1998)


def _table(*, text: str) -> Table:
    table = Declaration.model_validate(tomllib.loads(text)).table
    assert table is not None
    return table


def _read(
    *,
    cells: Sequence[str | None],
    text: str = QUARTER_SPREADSHEET,
    quarters: QuarterCells = FROM_1998,
) -> pl.DataFrame:
    # A table as the reader gives it, its prices beside its quarters
    raw = pl.LazyFrame(
        {HEADER: list(cells), PRICES: ["1"] * len(cells)},
        schema={HEADER: pl.String, PRICES: pl.String},
    )
    read = quarter_cells(table=_table(text=text), raw=raw, quarters=quarters).collect()
    assert read[PRICES].to_list() == ["1"] * len(cells)
    return read


def test_a_quarter_is_read_as_its_last_month_and_its_year_in_full() -> None:
    # Over a century's end too, the year following from the first's; an empty
    # cell stays empty, and the quarter below it follows the one above it
    cells = ["Sep 98", "Dec 98", None, "Mar 99", "Jun 99", "Sep 99", "Dec 99", "Mar 00"]

    assert _read(cells=cells)[HEADER].to_list() == [
        "Sep 1998",
        "Dec 1998",
        None,
        "Mar 1999",
        "Jun 1999",
        "Sep 1999",
        "Dec 1999",
        "Mar 2000",
    ]


def test_a_quarters_mark_is_kept_and_its_notes_number_left_out() -> None:
    # As the ONS writes note 3 after the first quarter it applies to, run on
    # after its year or after its mark, so a release that numbers its notes
    # otherwise, or marks a quarter otherwise, gives the same quarter
    cells = ["Sep 98", "Dec 983", "Mar 99 (r)", "Jun 99 (r) 4", "Sep 99 (p)"]

    read = _read(cells=cells)

    assert read[HEADER].to_list() == [
        "Sep 1998",
        "Dec 1998",
        "Mar 1999",
        "Jun 1999",
        "Sep 1999",
    ]
    assert read["marked_revised"].to_list() == [
        "false",
        "false",
        "true",
        "true",
        "false",
    ]
    assert read["marked_provisional"].to_list() == [
        "false",
        "false",
        "false",
        "false",
        "true",
    ]


def test_a_mark_whose_column_the_table_does_not_declare_is_not_kept() -> None:
    # Read less it all the same, as a period's cell is of a mark not kept
    text = QUARTER_SPREADSHEET.replace(MARKED_FLAG, "", 1).replace(
        PROVISIONAL_FLAG, "", 1
    )

    read = _read(cells=["Sep 98", "Dec 98 (r)"], text=text)

    assert read.to_dict(as_series=False) == {
        HEADER: ["Sep 1998", "Dec 1998"],
        PRICES: ["1", "1"],
    }


def test_a_quarter_is_read_by_whichever_name_its_column_has() -> None:
    old = 'time_format = "%b %Y"\n'
    assert old in QUARTER_SPREADSHEET
    text = QUARTER_SPREADSHEET.replace(old, f'{old}also_named = ["Period"]\n', 1)
    raw = pl.LazyFrame({"Period": ["Sep 98 (r)"]}, schema={"Period": pl.String})

    read = quarter_cells(table=_table(text=text), raw=raw, quarters=FROM_1998)

    assert read.collect().to_dict(as_series=False) == {
        "Period": ["Sep 1998"],
        "marked_revised": ["true"],
        "marked_provisional": ["false"],
    }


def test_a_column_the_header_lacks_is_left_for_the_cleaning_to_refuse() -> None:
    # As it refuses any declared column missing
    raw = pl.LazyFrame({PRICES: ["1"]}, schema={PRICES: pl.String})

    read = quarter_cells(
        table=_table(text=QUARTER_SPREADSHEET), raw=raw, quarters=FROM_1998
    )

    assert read.collect().to_dict(as_series=False) == {PRICES: ["1"]}


def test_a_header_cell_of_the_name_of_a_marks_column_fails_the_build() -> None:
    # Which the reader adds, so the sheet's own column would be lost
    raw = pl.LazyFrame(
        {HEADER: ["Sep 98"], "marked_revised": ["yes"]},
        schema={HEADER: pl.String, "marked_revised": pl.String},
    )

    with pytest.raises(CleanError) as raised:
        quarter_cells(
            table=_table(text=QUARTER_SPREADSHEET), raw=raw, quarters=FROM_1998
        )

    assert (
        "the table's header has marked_revised, the name of the column"
        " params.quarter_cells adds beside quarter"
    ) in str(raised.value)


@pytest.mark.parametrize(
    "cell",
    [
        pytest.param("Nov 98", id="no quarter's last month"),
        pytest.param("DEC 98", id="in capitals"),
        pytest.param("December 98", id="in full"),
        pytest.param("Dec 9", id="one digit"),
        pytest.param("Dec9 8", id="no space"),
        pytest.param("Dec ٩٨", id="digits of another script"),
        pytest.param("Dec 98a", id="a letter after it"),
        pytest.param("Dec 98 4", id="a spaced note with no mark"),
        pytest.param("Dec 98 [r]", id="a mark in square brackets"),
        pytest.param("Dec 98 (x)", id="another mark"),
        pytest.param("Dec 98 (r)4", id="a note run on after the mark"),
        pytest.param("Dec 98 (r) 4a", id="a letter in its note"),
        pytest.param("Dec 98 (r) 4 5", id="two notes"),
        pytest.param("1998 Q4", id="a quarter as Q4"),
        pytest.param("Note: Dec 98", id="a note"),
    ],
)
def test_a_cell_of_another_form_fails_the_build(cell: str) -> None:
    # So a row that is no quarter, or a quarter written otherwise, is not read
    # as one; the first cell refused is the first on the sheet
    with pytest.raises(CleanError) as raised:
        _read(cells=["Sep 98", cell, "Nov 1999"])

    assert (
        f"params.quarter_cells reads column {HEADER} as quarters, as Mar 19 (r) 4,"
        f" and {cell} is none"
    ) in str(raised.value)


def test_a_first_quarter_of_another_year_than_the_source_gives_fails_the_build() -> (
    None
):
    # So no two digits are read in another century, as a release that starts
    # its column a year later would have them
    with pytest.raises(CleanError) as raised:
        _read(cells=["Mar 99", "Jun 99"])

    assert (
        "params.quarters_from says the first quarter of column quarter is of"
        " 1998, and its first cell, Mar 99, gives another year"
    ) in str(raised.value)


def test_the_first_quarter_is_of_the_century_the_source_gives() -> None:
    # Its year's last two digits the same a century apart
    read = _read(
        cells=["Sep 98 (r)", "Dec 98"],
        quarters=QuarterCells(column=HEADER, first_year=2098),
    )

    assert read[HEADER].to_list() == ["Sep 2098", "Dec 2098"]


@pytest.mark.parametrize(
    ("cells", "refused"),
    [
        pytest.param(
            ["Sep 98", "Dec 98", "Jun 99", "Sep 99"],
            "Jun 99 follows Dec 98",
            id="a quarter dropped",
        ),
        pytest.param(
            ["Sep 98", "Dec 98", "Dec 98", "Mar 99"],
            "Dec 98 follows Dec 98",
            id="a quarter repeated",
        ),
        pytest.param(
            ["Sep 98", "Jun 98", "Mar 98"],
            "Jun 98 follows Sep 98",
            id="newest first",
        ),
        pytest.param(
            ["Sep 98", "Dec 98", "Mar 98", "Jun 98"],
            "Mar 98 follows Dec 98",
            id="a year that does not turn",
        ),
        pytest.param(
            ["Sep 98", "Dec 98", "Mar 00", "Jun 00"],
            "Mar 00 follows Dec 98",
            id="a year skipped",
        ),
        pytest.param(
            ["Sep 98", "Dec 1998", "Mar 1999"],
            "Dec 1998 follows Sep 98",
            id="a year in full, its last two digits read as a note",
        ),
        pytest.param(
            ["Sep 98", "Dec 98 (r) 3", "Mar 98 (r)"],
            "Mar 98 (r) follows Dec 98 (r) 3",
            id="as the sheet writes each",
        ),
    ],
)
def test_quarters_that_do_not_run_a_quarter_apart_fail_the_build(
    cells: list[str], refused: str
) -> None:
    # Each ends three months after the one above it, so a release that moves
    # a quarter to another key, or drops or repeats one, is not read unseen
    with pytest.raises(CleanError) as raised:
        _read(cells=cells)

    assert (
        f"params.quarter_cells reads column {HEADER} as quarters a quarter apart,"
        f" oldest first, and {refused}: a quarter dropped or repeated, or out of"
        " order"
    ) in str(raised.value)


def test_a_column_of_empty_cells_alone_reads_as_empty() -> None:
    # No first cell to judge, so nothing fails, for the validators to hold
    # back each key
    assert _read(cells=[None, None])[HEADER].to_list() == [None, None]

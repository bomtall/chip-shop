from dataclasses import dataclass
from typing import TYPE_CHECKING

import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import ValidationError

from fryer.core.declaration import Source
from fryer.core.sheet_layout import (
    FIGURE_COMMAS,
    REVISION_MARKS,
    Cell,
    GroupRows,
    LayoutError,
    MonthPeriods,
    MonthWritten,
    RowsElsewhere,
    SheetLayout,
    after_periods_of,
    before_periods_of,
    cell_at,
    column_letters,
    figure_commas_of,
    gaps_read,
    group_rows_of,
    keyless_rows_of,
    keyless_subtotals_of,
    layout_of,
    month_periods_of,
    period_cells_of,
    period_columns_of,
    period_unit_of,
    reads_as,
    revision_marks_of,
    rolling_periods_of,
    rows_elsewhere_of,
)
from tests.core.declarations import (
    AFTER,
    BEFORE,
    ELSEWHERE,
    GROUPS,
    KEYLESS,
    MEMBERS,
    MONTHS,
    SUBTOTALS,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

FETCH = {
    "fetch": "http_spreadsheet",
    "url": "https://data.example.org/visits-{key}.ods",
    "hosts": ["data.example.org"],
    "terms": "https://data.example.org/terms",
}
NEEDS = "http_spreadsheet needs params.sheet and params.header"
# The first row of a table headed in row 6, below a row of totals and a blank
# row, and below its units too where they are in row 7
BELOW_TOTALS = 9
BELOW_UNITS_AND_TOTALS = 10
# How a sheet named by its number is titled, and the source line right below
# its rows
TITLE = "Table 11: Synthetic visits by site"
FOOTER = "Source: synthetic data"


def _source(*, params: Mapping[str, str | float | bool]) -> Source:
    return Source.model_validate({**FETCH, "params": params})


@pytest.mark.parametrize(
    ("reference", "row", "column"),
    [("A1", 1, 1), ("Z9", 9, 26), ("AA10", 10, 27), ("XFD1048576", 1048576, 16384)],
)
def test_a_cell_is_named_as_a_sheet_shows_it(
    reference: str, row: int, column: int
) -> None:
    cell = cell_at(reference=reference)

    assert cell == Cell(row=row, column=column)
    assert cell.reference() == reference


@pytest.mark.parametrize(
    "reference",
    [
        "",
        "6",
        "A",
        "a6",
        "A0",
        "A06",
        "$A$6",
        "A6B",
        "A-1",
        "\N{FULLWIDTH LATIN CAPITAL LETTER A}6",
        "A\N{ARABIC-INDIC DIGIT SIX}",
    ],
)
def test_what_is_not_a_cell_is_refused(reference: str) -> None:
    with pytest.raises(LayoutError) as raised:
        cell_at(reference=reference)

    assert f"{reference!r} is not a cell" in str(raised.value)


@given(row=st.integers(min_value=1), column=st.integers(min_value=1, max_value=20_000))
def test_a_cell_reads_back_from_its_reference(row: int, column: int) -> None:
    cell = Cell(row=row, column=column)

    assert cell_at(reference=cell.reference()) == cell
    assert column_letters(column=column).isupper()


def test_a_layout_is_the_sheet_and_the_header_its_source_names() -> None:
    source = _source(
        params={"media_type": "text/csv", "sheet": "Table 1", "header": "B6"}
    )

    # Its rows start right below the header, as the source names no first row
    assert layout_of(source=source) == SheetLayout(
        sheet="Table 1",
        title=None,
        header=Cell(row=6, column=2),
        units_row=False,
        first_row=7,
        footer=None,
    )


@pytest.mark.parametrize(
    "first",
    [pytest.param(6, id="the header's own row"), pytest.param(2, id="above it")],
)
def test_a_layout_whose_rows_are_not_below_its_header_is_refused(first: int) -> None:
    # As a record, not only as a source's params, so none built directly reads
    # its header or the notes above it as rows
    with pytest.raises(ValidationError) as raised:
        SheetLayout(
            sheet="Table 1",
            title=None,
            header=Cell(row=6, column=2),
            units_row=False,
            first_row=first,
            footer=None,
        )

    assert f"the first row, {first}, is not below the header in row 6" in str(
        raised.value
    )


def test_a_layout_starts_its_rows_at_the_first_row_its_source_names() -> None:
    # Below the header, a row of totals and the blank row that parts them
    source = _source(
        params={"sheet": "Table 1", "header": "B6", "first_row": BELOW_TOTALS}
    )

    assert layout_of(source=source).first_row == BELOW_TOTALS


@pytest.mark.parametrize(
    "first",
    [
        pytest.param(7, id="right below the header"),
        pytest.param(6, id="the header's own row"),
        pytest.param(2, id="above the header"),
        pytest.param("9", id="text"),
        pytest.param(9.0, id="a float"),
        pytest.param(True, id="a flag"),
    ],
)
def test_a_first_row_that_passes_no_row_over_or_is_no_number_is_refused(
    *, first: str | float | bool
) -> None:
    source = _source(params={"sheet": "Table 1", "header": "B6", "first_row": first})

    with pytest.raises(LayoutError) as raised:
        layout_of(source=source)

    assert (
        "params.first_row is the number of the row the table's rows start in, below"
        " its totals and the blank row that parts them from its rows: a whole"
        " number, from 8 for a header in row 6"
    ) in str(raised.value)


def test_a_layout_reads_its_header_over_a_row_of_units_where_its_source_says() -> None:
    # Its rows right below the units, as the source names no first row
    units = _source(params={"sheet": "Table 1", "header": "A4", "units_row": True})
    # Its header on its own row, as before, when the source does not say
    alone = _source(params={"sheet": "Table 1", "header": "A4"})

    layout = layout_of(source=units)
    assert (layout.units_row, layout.header_end(), layout.first_row) == (True, 5, 6)
    layout = layout_of(source=alone)
    assert (layout.units_row, layout.header_end(), layout.first_row) == (False, 4, 5)


@pytest.mark.parametrize("units", ["true", 1, "(£)"])
def test_whether_a_row_of_units_is_below_the_header_is_a_flag(
    *, units: str | int
) -> None:
    source = _source(params={"sheet": "Table 1", "header": "A4", "units_row": units})

    with pytest.raises(LayoutError) as raised:
        layout_of(source=source)

    assert (
        "params.units_row is true or false: whether the row right below the header"
        " gives the unit of each column"
    ) in str(raised.value)


def test_a_first_row_below_a_row_of_units_starts_below_its_totals() -> None:
    # Below the header, its units, a row of totals and the blank row that
    # parts them
    params = {"sheet": "Table 1", "header": "B6", "units_row": True}
    source = _source(params={**params, "first_row": BELOW_UNITS_AND_TOTALS})

    assert layout_of(source=source).first_row == BELOW_UNITS_AND_TOTALS


@pytest.mark.parametrize(
    "first",
    [
        pytest.param(8, id="right below the units"),
        pytest.param(7, id="the units' own row"),
    ],
)
def test_a_first_row_that_passes_no_row_below_the_units_over_is_refused(
    *, first: int
) -> None:
    params = {"sheet": "Table 1", "header": "B6", "units_row": True}
    source = _source(params={**params, "first_row": first})

    with pytest.raises(LayoutError) as raised:
        layout_of(source=source)

    assert (
        "params.first_row is the number of the row the table's rows start in, below"
        " its totals and the blank row that parts them from its rows: a whole"
        " number, from 9 for a header in row 6 and its units in row 7"
    ) in str(raised.value)


def test_a_layout_whose_rows_start_at_its_units_is_refused() -> None:
    # As a record, so none built directly reads its units as a row
    with pytest.raises(ValidationError) as raised:
        SheetLayout(
            sheet="Table 1",
            title=None,
            header=Cell(row=6, column=2),
            units_row=True,
            first_row=7,
            footer=None,
        )

    assert (
        "the first row, 7, is not below the header in row 6 and its units in row 7"
    ) in str(raised.value)


@pytest.mark.parametrize(
    "params",
    [
        pytest.param({"header": "A6"}, id="no sheet"),
        pytest.param({"sheet": "", "header": "A6"}, id="an empty sheet"),
        pytest.param({"sheet": "Table 1"}, id="no header"),
        pytest.param({"sheet": "Table 1", "header": 6}, id="a header not text"),
    ],
)
def test_a_layout_needs_a_sheet_and_a_header(params: dict[str, str | int]) -> None:
    with pytest.raises(LayoutError) as raised:
        layout_of(source=_source(params=params))

    assert NEEDS in str(raised.value)


def test_a_header_that_is_no_cell_is_refused() -> None:
    with pytest.raises(LayoutError) as raised:
        layout_of(source=_source(params={"sheet": "Table 1", "header": "6A"}))

    assert "'6A' is not a cell" in str(raised.value)


@pytest.mark.parametrize(
    ("params", "expected"),
    [
        pytest.param({}, False, id="not given"),
        pytest.param({"period_columns": False}, False, id="false"),
        pytest.param({"period_columns": True}, True, id="true"),
    ],
)
def test_a_source_says_whether_its_periods_are_columns(
    params: dict[str, str | int | bool], *, expected: bool
) -> None:
    source = _source(params={"sheet": "Table 1", "header": "A6", **params})

    assert period_columns_of(source=source) is expected


@pytest.mark.parametrize("periods", ["true", 1])
def test_whether_periods_are_columns_is_a_flag(periods: str | int) -> None:
    source = _source(
        params={"sheet": "Table 1", "header": "A6", "period_columns": periods}
    )

    with pytest.raises(LayoutError) as raised:
        period_columns_of(source=source)

    assert "params.period_columns is true or false" in str(raised.value)


@dataclass(frozen=True, kw_only=True)
class Written:
    # A param by which a source says how its figures are written, what reads
    # it, and what its refusal says it is for
    param: str
    read: Callable[..., bool]
    says: str


WRITTEN = [
    pytest.param(
        Written(
            param=FIGURE_COMMAS,
            read=figure_commas_of,
            says="whether a comma parts the thousands of each of the table's figures",
        ),
        id="commas",
    ),
    pytest.param(
        Written(
            param=REVISION_MARKS,
            read=revision_marks_of,
            says="whether a period's cell may carry a revision's mark after its figure",
        ),
        id="marks",
    ),
]


@pytest.mark.parametrize("written", WRITTEN)
@pytest.mark.parametrize("flag", [False, True])
def test_a_source_says_whether_its_figures_are_written_so(
    written: Written, *, flag: bool
) -> None:
    given = _source(params={"sheet": "2", "header": "A6", written.param: flag})
    # Read as written, as before, when the source does not say
    not_given = _source(params={"sheet": "2", "header": "A6"})

    assert written.read(source=given) is flag
    assert written.read(source=not_given) is False


@pytest.mark.parametrize("written", WRITTEN)
@pytest.mark.parametrize("flag", ["true", 1])
def test_how_figures_are_written_is_a_flag(written: Written, flag: str | int) -> None:
    source = _source(params={"sheet": "2", "header": "A6", written.param: flag})

    with pytest.raises(LayoutError) as raised:
        written.read(source=source)

    assert f"params.{written.param} is true or false: {written.says}" in str(
        raised.value
    )


def test_a_layout_gives_the_title_and_the_footer_its_source_names() -> None:
    source = _source(
        params={"sheet": "11", "header": "A4", "title": TITLE, "footer": FOOTER}
    )

    layout = layout_of(source=source)

    assert (layout.title, layout.footer) == (TITLE, FOOTER)


@pytest.mark.parametrize("param", ["title", "footer"])
@pytest.mark.parametrize("start", ["", 11, True])
def test_a_title_or_footer_that_is_no_text_is_refused(
    param: str, *, start: str | int | bool
) -> None:
    source = _source(params={"sheet": "11", "header": "A4", param: start})

    with pytest.raises(LayoutError) as raised:
        layout_of(source=source)

    assert f"params.{param} is text: how the " in str(raised.value)


@pytest.mark.parametrize(
    "title",
    [
        pytest.param("... visits by site", id="a gap first"),
        pytest.param("...", id="a gap alone"),
        pytest.param("  ... visits", id="spaces before a gap"),
    ],
)
def test_a_title_that_does_not_start_with_how_the_title_starts_is_refused(
    title: str,
) -> None:
    # Any title would fit it, so a sheet given another table would be read
    source = _source(params={"sheet": "11", "header": "A4", "title": title})

    with pytest.raises(LayoutError) as raised:
        layout_of(source=source)

    assert (
        "params.title starts with how the sheet's title starts, before any ...,"
        f" which tells a sheet given another table from it, not with a gap: {title}"
    ) in str(raised.value)


def test_a_source_says_the_unit_its_figures_are_in() -> None:
    params = {"sheet": "1", "header": "A3", "period_columns": True}
    said = _source(params={**params, "period_unit": "£ million"})
    unsaid = _source(params=params)

    assert period_unit_of(source=said) == "£ million"
    # What stands in round brackets after a period left out whatever it is,
    # when the source says none
    assert period_unit_of(source=unsaid) is None


@pytest.mark.parametrize("unit", ["", 1, False])
def test_a_unit_that_is_no_text_is_refused(*, unit: str | int | bool) -> None:
    params = {"sheet": "1", "header": "A3", "period_columns": True}
    source = _source(params={**params, "period_unit": unit})

    with pytest.raises(LayoutError) as raised:
        period_unit_of(source=source)

    assert "params.period_unit is text: the unit the table's figures are in" in str(
        raised.value
    )


@pytest.mark.parametrize("unit", [" £ million", "£ million ", " "])
def test_a_unit_with_a_space_at_either_end_is_refused(*, unit: str) -> None:
    # As a header's unit is read without them, so it would match no header
    params = {"sheet": "1", "header": "A3", "period_columns": True}
    source = _source(params={**params, "period_unit": unit})

    with pytest.raises(LayoutError) as raised:
        period_unit_of(source=source)

    assert (
        "params.period_unit has no space at either end, as a unit a period's"
        f" header gives is read without them: '{unit}'"
    ) in str(raised.value)


def test_a_source_names_the_column_whose_cells_are_periods() -> None:
    named = _source(params={"sheet": "1", "header": "A3", "period_cells": "month"})
    unnamed = _source(params={"sheet": "1", "header": "A3"})

    assert period_cells_of(source=named) == "month"
    # Every cell read as it is written, as before, when the source names none
    assert period_cells_of(source=unnamed) is None


@pytest.mark.parametrize("column", ["", 1, False])
def test_a_column_of_periods_named_by_no_text_is_refused(
    *, column: str | int | bool
) -> None:
    source = _source(params={"sheet": "1", "header": "A3", "period_cells": column})

    with pytest.raises(LayoutError) as raised:
        period_cells_of(source=source)

    assert (
        "params.period_cells is text: the name of the column the table declares"
        in str(raised.value)
    )


def test_a_source_names_the_column_whose_cells_are_three_months_running() -> None:
    params = {"sheet": "1", "header": "A8"}
    named = _source(params={**params, "rolling_periods": "period"})

    assert rolling_periods_of(source=named) == "period"
    # Every cell read as it is written, as before, when the source names none
    assert rolling_periods_of(source=_source(params=params)) is None


@pytest.mark.parametrize("column", ["", 1, False])
def test_a_column_of_three_months_running_named_by_no_text_is_refused(
    *, column: str | int | bool
) -> None:
    source = _source(params={"sheet": "1", "header": "A8", "rolling_periods": column})

    with pytest.raises(LayoutError) as raised:
        rolling_periods_of(source=source)

    assert (
        "params.rolling_periods is text: the name of the column the table declares"
        in str(raised.value)
    )


def test_a_source_counts_the_rows_with_no_key_that_carry_nothing() -> None:
    counted = _source(params={"sheet": "1", "header": "A3", "keyless_rows": KEYLESS})
    uncounted = _source(params={"sheet": "1", "header": "A3"})

    assert keyless_rows_of(source=counted) == KEYLESS
    # Every row read, as before, when the source counts none
    assert keyless_rows_of(source=uncounted) is None


@pytest.mark.parametrize(
    "count",
    [
        pytest.param(0, id="none"),
        pytest.param(-1, id="fewer than none"),
        pytest.param("2", id="text"),
        pytest.param(2.0, id="a float"),
        pytest.param(True, id="a flag"),
    ],
)
def test_a_count_of_rows_with_no_key_that_is_no_whole_number_is_refused(
    *, count: str | float | bool
) -> None:
    source = _source(params={"sheet": "1", "header": "A3", "keyless_rows": count})

    with pytest.raises(LayoutError) as raised:
        keyless_rows_of(source=source)

    assert (
        "params.keyless_rows is how many rows of the table have an empty cell in"
        " their key and carry nothing, each passed over: a whole number, from 1"
    ) in str(raised.value)


def test_a_source_counts_the_subtotals_with_no_key() -> None:
    counted = _source(
        params={"sheet": "1", "header": "A3", "keyless_subtotals": SUBTOTALS}
    )
    uncounted = _source(params={"sheet": "1", "header": "A3"})

    assert keyless_subtotals_of(source=counted) == SUBTOTALS
    # Every row read, as before, when the source counts none
    assert keyless_subtotals_of(source=uncounted) is None


@pytest.mark.parametrize(
    "count",
    [
        pytest.param(0, id="none"),
        pytest.param("4", id="text"),
        pytest.param(True, id="a flag"),
    ],
)
def test_a_count_of_subtotals_with_no_key_that_is_no_whole_number_is_refused(
    *, count: str | int | bool
) -> None:
    # As a count of rows that carry nothing is, by the same reading
    source = _source(params={"sheet": "1", "header": "A3", "keyless_subtotals": count})

    with pytest.raises(LayoutError) as raised:
        keyless_subtotals_of(source=source)

    assert (
        "params.keyless_subtotals is how many rows of the table have an empty cell"
        " in their key and are subtotals of others, each passed over: a whole"
        " number, from 1"
    ) in str(raised.value)


# A table of period columns, as a source that says how the columns after its
# periods start gives
WIDE = {"sheet": "Table_2", "header": "A3", "period_columns": True}


def test_a_source_says_how_each_column_after_its_periods_starts() -> None:
    said = _source(params={**WIDE, "after_periods": AFTER})
    unsaid = _source(params=WIDE)

    assert after_periods_of(source=said) == ("Change", "Percentage change")
    # Every header cell but the id columns a period, as before, when the
    # source says none
    assert after_periods_of(source=unsaid) is None


def test_each_start_is_read_as_one_line_as_a_header_cell_is() -> None:
    # So a start is declared as the header cell reads
    source = _source(
        params={**WIDE, "after_periods": " Year  ending ;Change in\nthe latest year"}
    )

    assert after_periods_of(source=source) == (
        "Year ending",
        "Change in the latest year",
    )


@pytest.mark.parametrize("starts", ["", 1, True])
def test_starts_that_are_no_text_are_refused(*, starts: str | int | bool) -> None:
    source = _source(params={**WIDE, "after_periods": starts})

    with pytest.raises(LayoutError) as raised:
        after_periods_of(source=source)

    assert (
        "params.after_periods is text: how each column after the periods starts,"
        " the starts parted by ;"
    ) in str(raised.value)


@pytest.mark.parametrize(
    "starts",
    [
        pytest.param("Change;", id="last"),
        pytest.param("; Change", id="first"),
        pytest.param("Change;  ;Percentage change", id="spaces alone"),
    ],
)
def test_an_empty_start_is_refused(starts: str) -> None:
    # Which every header cell starts with, so every one would be left out
    source = _source(params={**WIDE, "after_periods": starts})

    with pytest.raises(LayoutError) as raised:
        after_periods_of(source=source)

    assert (
        "params.after_periods is how each column after the periods starts, the"
        " starts parted by ;, and none of them empty, which every header cell"
        f" starts with: {starts}"
    ) in str(raised.value)


@pytest.mark.parametrize(
    "periods",
    [
        pytest.param({}, id="not given"),
        pytest.param({"period_columns": False}, id="false"),
    ],
)
def test_starts_of_columns_after_periods_that_are_not_columns_are_refused(
    periods: dict[str, bool],
) -> None:
    # Nothing else ends a table's periods, so they would be left unread
    source = _source(
        params={"sheet": "Table_2", "header": "A3", **periods, "after_periods": AFTER}
    )

    with pytest.raises(LayoutError) as raised:
        after_periods_of(source=source)

    assert (
        "params.after_periods says where the periods of a table of period columns"
        " end, so is given only beside params.period_columns = true"
    ) in str(raised.value)


def test_a_source_says_how_each_column_before_its_periods_reads() -> None:
    said = _source(params={**WIDE, "before_periods": BEFORE})
    unsaid = _source(params=WIDE)

    assert before_periods_of(source=said) == (
        "... emphasised",
        "Share of all homes",
        "Percentage change",
    )
    # Every header cell but the id columns a period, as before, when the
    # source says none
    assert before_periods_of(source=unsaid) is None


def test_each_part_is_read_as_one_line_as_a_header_cell_is() -> None:
    # So a part is declared as the header cell reads
    source = _source(
        params={**WIDE, "before_periods": " ...  emphasised ;Share of\nall homes"}
    )

    assert before_periods_of(source=source) == ("... emphasised", "Share of all homes")


@pytest.mark.parametrize("parts", ["", 1, True])
def test_parts_that_are_no_text_are_refused(*, parts: str | int | bool) -> None:
    source = _source(params={**WIDE, "before_periods": parts})

    with pytest.raises(LayoutError) as raised:
        before_periods_of(source=source)

    assert (
        "params.before_periods is text: how each column before the periods reads,"
        " as a title does, around each ..., parted by ;"
    ) in str(raised.value)


@pytest.mark.parametrize(
    "parts",
    [
        pytest.param("... emphasised;", id="last"),
        pytest.param("; Share of all homes", id="first"),
        pytest.param("... emphasised;  ;Share of all homes", id="spaces alone"),
    ],
)
def test_an_empty_part_is_refused(parts: str) -> None:
    # Which every header cell reads as, so every one would be left out
    source = _source(params={**WIDE, "before_periods": parts})

    with pytest.raises(LayoutError) as raised:
        before_periods_of(source=source)

    assert (
        "params.before_periods is how each column before the periods reads, as a"
        " title does, around each ..., parted by ;, and none of them empty, which"
        f" every header cell reads as: {parts}"
    ) in str(raised.value)


@pytest.mark.parametrize(
    ("parts", "refused"),
    [
        pytest.param("...; Share of all homes", "...", id="a gap"),
        pytest.param("Share of all homes; ... ...", "... ...", id="two gaps"),
        pytest.param("......", "......", id="two gaps with nothing between"),
        pytest.param("...15; Share of all homes", "...15", id="a year's figures"),
        pytest.param("... emphasised; ...(", "...(", id="a bracket"),
        pytest.param("2015", "2015", id="a year"),
        pytest.param("... (%)", "... (%)", id="a unit of no letter"),
    ],
)
def test_a_part_of_no_letter_is_refused(parts: str, refused: str) -> None:
    # Which a year's header cell may read as by its figures and brackets, and
    # every header cell by a gap alone, so the years before the last such
    # cell would be passed over
    source = _source(params={**WIDE, "before_periods": parts})

    with pytest.raises(LayoutError) as raised:
        before_periods_of(source=source)

    assert (
        "params.before_periods gives a part with no letter outside its ..., which"
        " a year's header cell may read as by its figures and brackets, or every"
        f" header cell by a gap alone, so would pass periods over: {refused}"
    ) in str(raised.value)


@pytest.mark.parametrize(
    "periods",
    [
        pytest.param({}, id="not given"),
        pytest.param({"period_columns": False}, id="false"),
    ],
)
def test_parts_of_columns_before_periods_that_are_not_columns_are_refused(
    periods: dict[str, bool],
) -> None:
    # Nothing else starts a table's periods, so they would be left unread
    source = _source(
        params={"sheet": "Table_2", "header": "A3", **periods, "before_periods": BEFORE}
    )

    with pytest.raises(LayoutError) as raised:
        before_periods_of(source=source)

    assert (
        "params.before_periods says where the periods of a table of period columns"
        " start, so is given only beside params.period_columns = true"
    ) in str(raised.value)


@pytest.mark.parametrize(
    ("pattern", "reads"),
    [
        pytest.param("2023 emphasised (Mt)", True, id="no gap"),
        pytest.param("2023", True, id="its start alone"),
        pytest.param("... emphasised", True, id="a gap first"),
        pytest.param("... emphasised ...", True, id="a gap last too"),
        pytest.param("2023 ... (Mt)", True, id="a gap between"),
        pytest.param("2022 ...", False, id="another start"),
        pytest.param("... highlighted", False, id="a part it does not hold"),
        pytest.param("... (Mt) ... emphasised", False, id="parts out of order"),
        pytest.param("... 2023 ... 2023", False, id="a part once only"),
    ],
)
def test_a_text_reads_as_its_start_then_each_part_after_a_gap_in_order(
    *, pattern: str, reads: bool
) -> None:
    assert reads_as(text="2023 emphasised (Mt)", pattern=pattern) == reads


@pytest.mark.parametrize(
    ("pattern", "gaps"),
    [
        pytest.param("2023 emphasised (Mt)", (), id="no gap"),
        pytest.param("... emphasised", ("2023",), id="a gap first"),
        pytest.param("... emphasised ...", ("2023", "(Mt)"), id="a gap last too"),
        pytest.param("2023 ... (Mt)", ("emphasised",), id="a gap between"),
        pytest.param("......(Mt)", ("", "2023 emphasised "), id="two gaps together"),
        pytest.param("... highlighted", None, id="a part it does not hold"),
    ],
)
def test_each_gap_stands_for_the_text_up_to_the_part_after_it(
    pattern: str, gaps: tuple[str, ...] | None
) -> None:
    # And a gap last for the rest, as reads_as reads it
    assert gaps_read(text="2023 emphasised (Mt)", pattern=pattern) == gaps


# A table some of whose rows another declaration reads, each told by its
# area's name, as a source that says so gives
ELSEWHERE_PARAMS = {
    **WIDE,
    "rows_elsewhere_by": "area_name",
    "rows_elsewhere": ELSEWHERE,
}


def test_a_source_says_which_rows_another_declaration_reads() -> None:
    said = _source(params=ELSEWHERE_PARAMS)
    unsaid = _source(params=WIDE)

    assert rows_elsewhere_of(source=said) == RowsElsewhere(
        column="area_name", labels=("Fixture Vale", "Fixture-on-Sea")
    )
    # Every row read, as before, when the source says none
    assert rows_elsewhere_of(source=unsaid) is None


def test_each_label_is_read_less_the_spaces_at_its_ends() -> None:
    # As a text cell is read, so the spaces beside a semicolon are no part of
    # it, but those within it are
    source = _source(
        params={**ELSEWHERE_PARAMS, "rows_elsewhere": " Fixture  Vale ;Fixture-on-Sea"}
    )

    elsewhere = rows_elsewhere_of(source=source)

    assert elsewhere is not None
    assert elsewhere.labels == ("Fixture  Vale", "Fixture-on-Sea")


@pytest.mark.parametrize("left_out", ["rows_elsewhere", "rows_elsewhere_by"])
def test_the_rows_another_declaration_reads_are_given_by_both_params(
    left_out: str,
) -> None:
    # The labels mean nothing without the column that gives them, nor the
    # column without its labels
    params = {
        name: value for name, value in ELSEWHERE_PARAMS.items() if name != left_out
    }

    with pytest.raises(LayoutError) as raised:
        rows_elsewhere_of(source=_source(params=params))

    assert (
        "params.rows_elsewhere and params.rows_elsewhere_by are given together:"
        " the labels of the rows another declaration reads, and the column the"
        " table declares that gives them"
    ) in str(raised.value)


@pytest.mark.parametrize(
    ("name", "says"),
    [
        pytest.param(
            "rows_elsewhere",
            "the labels of the rows another declaration reads, parted by ;",
            id="the labels",
        ),
        pytest.param(
            "rows_elsewhere_by",
            "the name of the column the table declares whose label tells the rows"
            " another declaration reads",
            id="the column",
        ),
    ],
)
@pytest.mark.parametrize("given", ["", 1, True])
def test_rows_another_declaration_reads_given_by_no_text_are_refused(
    *, name: str, says: str, given: str | int | bool
) -> None:
    source = _source(params={**ELSEWHERE_PARAMS, name: given})

    with pytest.raises(LayoutError) as raised:
        rows_elsewhere_of(source=source)

    assert f"params.{name} is text: {says}" in str(raised.value)


@pytest.mark.parametrize(
    "labels",
    [
        pytest.param("Fixture Vale;", id="last"),
        pytest.param("; Fixture Vale", id="first"),
        pytest.param("Fixture Vale;  ;Fixture-on-Sea", id="spaces alone"),
    ],
)
def test_an_empty_label_is_refused(labels: str) -> None:
    # Which no row gives, its empty cell being none
    source = _source(params={**ELSEWHERE_PARAMS, "rows_elsewhere": labels})

    with pytest.raises(LayoutError) as raised:
        rows_elsewhere_of(source=source)

    assert (
        "params.rows_elsewhere is the labels of the rows another declaration"
        f" reads, parted by ;, and none of them empty: {labels}"
    ) in str(raised.value)


@pytest.mark.parametrize(
    ("pattern", "expected"),
    [
        pytest.param(
            MONTHS,
            MonthPeriods(words="Year ending ", month=MonthWritten.IN_FULL),
            id="words and the month in full",
        ),
        pytest.param(
            "%b %Y",
            MonthPeriods(words="", month=MonthWritten.SHORT),
            id="the month cut short alone",
        ),
        pytest.param(
            " Year  ending\n%B %Y ",
            MonthPeriods(words="Year ending ", month=MonthWritten.IN_FULL),
            id="as one line, as a header cell is read",
        ),
    ],
)
def test_a_source_says_how_a_period_of_a_second_kind_is_headed(
    pattern: str, expected: MonthPeriods
) -> None:
    source = _source(params={**WIDE, "month_periods": pattern})

    assert month_periods_of(source=source) == expected


def test_every_period_is_of_the_tables_own_kind_where_its_source_says_none() -> None:
    assert month_periods_of(source=_source(params=WIDE)) is None


@pytest.mark.parametrize("pattern", ["", 1, True])
def test_a_heading_of_a_second_kind_that_is_no_text_is_refused(
    *, pattern: str | int | bool
) -> None:
    source = _source(params={**WIDE, "month_periods": pattern})

    with pytest.raises(LayoutError) as raised:
        month_periods_of(source=source)

    assert (
        "params.month_periods is text: how the header cell of a period of the"
        " second kind reads, as Year ending %B %Y"
    ) in str(raised.value)


@pytest.mark.parametrize(
    "pattern",
    [
        pytest.param("Year ending %B", id="no year"),
        pytest.param("Year ending %Y", id="no month"),
        pytest.param("%Y %b", id="the year first"),
        pytest.param("Year ending %B%Y", id="no space before the year"),
        pytest.param("Year ending %m %Y", id="the month as a number"),
        pytest.param("%d %B %Y", id="a day"),
        pytest.param("Year ending %B %Y Q%q", id="more after the year"),
    ],
)
def test_a_heading_of_a_second_kind_written_otherwise_is_refused(
    pattern: str,
) -> None:
    # So every period of the kind is read by the codes the reader knows, and
    # none by one it would take for words
    source = _source(params={**WIDE, "month_periods": pattern})

    with pytest.raises(LayoutError) as raised:
        month_periods_of(source=source)

    assert (
        "params.month_periods reads as the header cell of a period of the second"
        " kind does, as a time_format writes it: the words before its month, if"
        " any, then %B or %b, then a space and %Y, as Year ending %B %Y or %b %Y,"
        f" and no other code: {pattern}"
    ) in str(raised.value)


@pytest.mark.parametrize(
    "periods",
    [
        pytest.param({}, id="not given"),
        pytest.param({"period_columns": False}, id="false"),
    ],
)
def test_a_heading_of_a_second_kind_of_periods_that_are_not_columns_is_refused(
    periods: dict[str, bool],
) -> None:
    # No other table's header names a period, so it would be left unread
    source = _source(
        params={"sheet": "Table_2", "header": "A3", **periods, "month_periods": MONTHS}
    )

    with pytest.raises(LayoutError) as raised:
        month_periods_of(source=source)

    assert (
        "params.month_periods says how a table of period columns heads its"
        " periods of a second kind, so is given only beside params.period_columns"
        " = true"
    ) in str(raised.value)


# A table whose rows come in groups, each led by a row of its own, told by
# its area's name and named by its area's code, as a source that says so
# gives
GROUP_PARAMS = {
    **WIDE,
    "group_rows_by": "area_name",
    "group_rows": GROUPS,
    "group_named_by": "area_code",
}


def test_a_source_says_which_rows_lead_a_group() -> None:
    said = _source(params=GROUP_PARAMS)
    unsaid = _source(params=WIDE)

    assert group_rows_of(source=said) == GroupRows(
        column="area_name",
        labels=("Fixture Region", "Other Region"),
        named_by="area_code",
        members=None,
    )
    # No row leads a group, as before, when the source says none
    assert group_rows_of(source=unsaid) is None


def test_each_group_rows_label_is_read_less_the_spaces_at_its_ends() -> None:
    # As a text cell is read, so the spaces beside a semicolon are no part of
    # it, but those within it are
    source = _source(
        params={**GROUP_PARAMS, "group_rows": " Fixture  Region ;Other Region"}
    )

    groups = group_rows_of(source=source)

    assert groups is not None
    assert groups.labels == ("Fixture  Region", "Other Region")


@pytest.mark.parametrize("left_out", ["group_rows", "group_rows_by", "group_named_by"])
def test_the_rows_that_lead_a_group_are_given_by_all_three_params(
    left_out: str,
) -> None:
    # The labels mean nothing without the column that gives them, nor either
    # without the column that names each group
    params = {name: value for name, value in GROUP_PARAMS.items() if name != left_out}

    with pytest.raises(LayoutError) as raised:
        group_rows_of(source=_source(params=params))

    assert (
        "params.group_rows, params.group_rows_by and params.group_named_by are"
        " given together: the labels of the group rows, the column the table"
        " declares that gives them, and the column whose cell of a group row"
        " names its group"
    ) in str(raised.value)


@pytest.mark.parametrize(
    ("name", "says"),
    [
        pytest.param(
            "group_rows",
            "the labels of the group rows, in the order the groups come, parted by ;",
            id="the labels",
        ),
        pytest.param(
            "group_rows_by",
            "the name of the column the table declares whose label tells each"
            " group row",
            id="the column that tells them",
        ),
        pytest.param(
            "group_named_by",
            "the name of the column the table declares whose cell of a group row"
            " names its group",
            id="the column that names each group",
        ),
    ],
)
@pytest.mark.parametrize("given", ["", 1, True])
def test_rows_that_lead_a_group_given_by_no_text_are_refused(
    *, name: str, says: str, given: str | int | bool
) -> None:
    source = _source(params={**GROUP_PARAMS, name: given})

    with pytest.raises(LayoutError) as raised:
        group_rows_of(source=source)

    assert f"params.{name} is text: {says}" in str(raised.value)


@pytest.mark.parametrize(
    "labels",
    [
        pytest.param("Fixture Region;", id="last"),
        pytest.param("; Fixture Region", id="first"),
        pytest.param("Fixture Region;  ;Other Region", id="spaces alone"),
    ],
)
def test_an_empty_label_of_a_group_row_is_refused(labels: str) -> None:
    # Which no row gives, its empty cell being none
    source = _source(params={**GROUP_PARAMS, "group_rows": labels})

    with pytest.raises(LayoutError) as raised:
        group_rows_of(source=source)

    assert (
        "params.group_rows is the labels of the group rows, in the order the"
        f" groups come, parted by ;, and none of them empty: {labels}"
    ) in str(raised.value)


def test_a_source_names_the_rows_each_group_row_leads() -> None:
    # Each label less the spaces at its ends, as a text cell is read
    source = _source(params={**GROUP_PARAMS, "group_members": MEMBERS})

    groups = group_rows_of(source=source)

    assert groups is not None
    assert groups.members == {
        "Fixture Region": ("Fixtureland", "Fixture-on-Sea"),
        "Other Region": ("Fixture Vale",),
    }


def test_the_rows_each_group_row_leads_are_named_only_beside_the_group_rows() -> None:
    # As they are the rows of groups no param names
    with pytest.raises(LayoutError) as raised:
        group_rows_of(source=_source(params={**WIDE, "group_members": MEMBERS}))

    assert (
        "params.group_members names the rows each group row leads, so is given"
        " only with params.group_rows, params.group_rows_by and"
        " params.group_named_by"
    ) in str(raised.value)


@pytest.mark.parametrize(
    ("members", "part"),
    [
        pytest.param(
            "Fixture Region Fixtureland", "Fixture Region Fixtureland", id="no colon"
        ),
        pytest.param(
            "New Region: Fixtureland", "New Region: Fixtureland", id="no group row"
        ),
        pytest.param(
            "Fixture Region: Fixtureland |",
            "Fixture Region: Fixtureland |",
            id="an empty row",
        ),
        pytest.param("Other Region:", "Other Region:", id="no rows"),
    ],
)
def test_rows_of_a_group_row_named_otherwise_are_refused(
    members: str, part: str
) -> None:
    source = _source(params={**GROUP_PARAMS, "group_members": members})

    with pytest.raises(LayoutError) as raised:
        group_rows_of(source=source)

    assert (
        "params.group_members is each group row's label, then : and the labels of"
        " the rows it leads, parted by |, each group parted from the next by ;,"
        " each group a group row params.group_rows names, and none of the labels"
        f" empty: {part}"
    ) in str(raised.value)


@pytest.mark.parametrize(
    "members",
    [
        pytest.param(
            "Other Region: Fixture Vale; Other Region: Fixtureland", id="a group twice"
        ),
        pytest.param("Other Region: Fixture Vale | Fixture Vale", id="a row twice"),
    ],
)
def test_rows_of_a_group_row_given_more_than_once_are_refused(members: str) -> None:
    # As which rows the group leads is left unsaid
    source = _source(params={**GROUP_PARAMS, "group_members": members})

    with pytest.raises(LayoutError) as raised:
        group_rows_of(source=source)

    assert (
        "params.group_members gives the rows Other Region leads more than once,"
        " or one of them twice"
    ) in str(raised.value)


def test_a_group_row_among_the_rows_another_leads_is_refused() -> None:
    # As a row of its label leads a group of its own
    source = _source(
        params={
            **GROUP_PARAMS,
            "group_members": "Fixture Region: Fixtureland | Other Region",
        }
    )

    with pytest.raises(LayoutError) as raised:
        group_rows_of(source=source)

    assert (
        "params.group_members gives Other Region among the rows Fixture Region"
        " leads, a group row's label, which leads a group of its own"
    ) in str(raised.value)


def test_a_label_of_a_group_row_given_twice_is_refused() -> None:
    # As the order of the groups it would lead is left unsaid
    source = _source(
        params={
            **GROUP_PARAMS,
            "group_rows": "Other Region; Fixture Region; Other Region",
        }
    )

    with pytest.raises(LayoutError) as raised:
        group_rows_of(source=source)

    assert (
        "params.group_rows gives Other Region more than once, where it gives the"
        " labels of the group rows in the order the groups come"
    ) in str(raised.value)

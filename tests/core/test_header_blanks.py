from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import Source
from fryer.core.header_blanks import HeaderBlanks, UnheadedColumn, header_blanks_of
from fryer.core.sheet_layout import Cell, LayoutError
from tests.clean.sheet_tables import NO_BLANKS

if TYPE_CHECKING:
    from collections.abc import Mapping

FETCH = {
    "fetch": "ons_dataset",
    "url": "https://data.example.org/jobs",
    "hosts": ["data.example.org"],
    "terms": "https://data.example.org/terms",
}
# The header's first cell, A6, and B6
A6 = Cell(row=6, column=1)
B6 = Cell(row=6, column=2)


def _source(*, params: Mapping[str, str]) -> Source:
    return Source.model_validate(
        {**FETCH, "params": {"sheet": "Current", "header": "A6", **params}}
    )


def test_a_header_runs_over_the_blank_cells_its_source_names() -> None:
    # A column read by the name given, whatever the spaces, a name over lines
    # read as one line, as a header cell's is, and the columns blank
    # throughout, by their numbers, in the order given
    source = _source(
        params={
            "unheaded_columns": "A: quarter; AB :level  of\nall",
            "blank_columns": "C; B",
        }
    )

    assert header_blanks_of(source=source, header=A6) == HeaderBlanks(
        unheaded=(
            UnheadedColumn(column=1, name="quarter"),
            UnheadedColumn(column=28, name="level of all"),
        ),
        blank_columns=(3, 2),
    )


def test_a_source_that_names_no_blank_cell_reads_its_header_as_before() -> None:
    # To its first blank cell, as every one did
    assert header_blanks_of(source=_source(params={}), header=A6) == NO_BLANKS


@pytest.mark.parametrize(
    "written",
    [
        pytest.param("A quarter", id="no colon"),
        pytest.param("A:", id="no name"),
        pytest.param(": quarter", id="no letters"),
        pytest.param("a: quarter", id="in lower case"),
        pytest.param("A1: quarter", id="a cell"),
        pytest.param("A: quarter;", id="an empty part"),
    ],
)
def test_a_blank_header_cell_named_otherwise_is_refused(written: str) -> None:
    source = _source(params={"unheaded_columns": written})

    with pytest.raises(LayoutError) as raised:
        header_blanks_of(source=source, header=A6)

    assert (
        "params.unheaded_columns is the letters of each column whose header cell"
        " is blank, then : and the name it is read by, each column parted from the"
        " next by ;, as A: quarter"
    ) in str(raised.value)


@pytest.mark.parametrize(
    "written",
    [
        pytest.param("", id="empty"),
        pytest.param("B;", id="an empty part"),
        pytest.param("b", id="in lower case"),
        pytest.param("B6", id="a cell"),
    ],
)
def test_a_blank_column_named_otherwise_is_refused(written: str) -> None:
    source = _source(params={"blank_columns": written})

    with pytest.raises(LayoutError) as raised:
        header_blanks_of(source=source, header=A6)

    assert "params.blank_columns is" in str(raised.value)
    assert "the letters of each column blank throughout, parted by ;, as B" in str(
        raised.value
    )


@pytest.mark.parametrize(
    ("params", "refused"),
    [
        pytest.param(
            {"unheaded_columns": "B: quarter", "blank_columns": "B"},
            "give column B more than once",
            id="both",
        ),
        pytest.param(
            {"blank_columns": "C; C"}, "give column C more than once", id="twice"
        ),
        pytest.param(
            {"unheaded_columns": "A: quarter"}, "give column A left of B6", id="left"
        ),
    ],
)
def test_a_blank_header_cell_given_twice_or_off_the_header_is_refused(
    params: dict[str, str], refused: str
) -> None:
    # Each is one the header runs over, once, so none is read two ways or
    # left unread
    with pytest.raises(LayoutError) as raised:
        header_blanks_of(source=_source(params=params), header=B6)

    assert (
        f"params.unheaded_columns and params.blank_columns {refused}, where each"
        " gives a column the header runs over once, from its first cell rightwards"
    ) in str(raised.value)

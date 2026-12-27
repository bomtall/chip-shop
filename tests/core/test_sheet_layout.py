import pytest
from hypothesis import given
from hypothesis import strategies as st

from fryer.core.declaration import Source
from fryer.core.sheet_layout import (
    Cell,
    LayoutError,
    SheetLayout,
    cell_at,
    column_letters,
    layout_of,
)

FETCH = {
    "fetch": "http_spreadsheet",
    "url": "https://data.example.org/visits-{key}.ods",
    "hosts": ["data.example.org"],
    "terms": "https://data.example.org/terms",
}
NEEDS = "http_spreadsheet needs params.sheet and params.header"


def _source(*, params: dict[str, str | int]) -> Source:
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

    assert layout_of(source=source) == SheetLayout(
        sheet="Table 1", header=Cell(row=6, column=2)
    )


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

from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import Source
from fryer.core.quarter_cells import QuarterCells, quarter_cells_of
from fryer.core.sheet_layout import LayoutError

if TYPE_CHECKING:
    from collections.abc import Mapping

FETCH = {
    "fetch": "ons_dataset",
    "url": "https://data.example.org/jobs",
    "hosts": ["data.example.org"],
    "terms": "https://data.example.org/terms",
}
TOGETHER = (
    "params.quarter_cells and params.quarters_from are given together: the"
    " column of quarters the table declares, and the year of its first"
)


def _source(*, params: Mapping[str, str | float | bool]) -> Source:
    return Source.model_validate({**FETCH, "params": params})


def test_a_source_names_its_column_of_quarters_and_the_year_of_the_first() -> None:
    quarters = quarter_cells_of(
        source=_source(params={"quarter_cells": "quarter", "quarters_from": 1959})
    )

    assert quarters == QuarterCells(column="quarter", first_year=1959)


def test_a_source_of_no_quarters_reads_every_cell_as_written() -> None:
    assert quarter_cells_of(source=_source(params={"sheet": "Current"})) is None


@pytest.mark.parametrize(
    "params",
    [
        pytest.param({"quarter_cells": "quarter"}, id="no year"),
        pytest.param({"quarters_from": 1959}, id="no column"),
    ],
)
def test_a_column_of_quarters_and_its_first_year_are_given_together(
    params: Mapping[str, str | int],
) -> None:
    with pytest.raises(LayoutError) as raised:
        quarter_cells_of(source=_source(params=params))

    assert TOGETHER in str(raised.value)


@pytest.mark.parametrize("first", [0, True, "1959", 1959.0])
def test_a_first_year_of_no_year_is_refused(*, first: int | bool | str) -> None:
    params = {"quarter_cells": "quarter", "quarters_from": first}

    with pytest.raises(LayoutError) as raised:
        quarter_cells_of(source=_source(params=params))

    assert (
        "params.quarters_from is the year, in full, of the quarter the first cell"
        " of params.quarter_cells gives by its last two digits: a whole number, as"
        " 1959"
    ) in str(raised.value)


def test_a_column_of_quarters_named_by_no_text_is_refused() -> None:
    params = {"quarter_cells": 3, "quarters_from": 1959}

    with pytest.raises(LayoutError) as raised:
        quarter_cells_of(source=_source(params=params))

    assert (
        "params.quarter_cells is text: the name of the column the table declares"
    ) in str(raised.value)

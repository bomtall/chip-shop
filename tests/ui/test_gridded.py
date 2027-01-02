from typing import TYPE_CHECKING

import pytest

from fryer.ui.binned import ROWS
from fryer.ui.gridded import GridError, Places, gridded
from fryer.ui.relation import connected
from tests.ui.large_space import LIMITS, places, sales

if TYPE_CHECKING:
    from pathlib import Path

    import duckdb


def _placed(*, root: Path) -> tuple[duckdb.DuckDBPyRelation, Places]:
    connection = connected(limits=LIMITS)
    looked_up = Places(
        relation=places(root=root, connection=connection),
        key="postcode",
        latitude="latitude",
        longitude="longitude",
    )
    return sales(root=root, connection=connection), looked_up


def test_rows_are_counted_in_the_cell_their_place_is_in(tmp_path: Path) -> None:
    relation, looked_up = _placed(root=tmp_path)

    mapped = gridded(relation=relation, on="postcode", places=looked_up, degrees=0.1)

    # Two sales at ZZ1 1AA and two at ZZ1 1AB, a cell apart; the rest have
    # no postcode, one with no place, or one the lookup does not hold
    assert mapped.frame.select("latitude", "longitude", ROWS).rows() == [
        (pytest.approx(51.55), pytest.approx(-0.25), 2),
        (pytest.approx(51.55), pytest.approx(-0.15), 2),
    ]
    assert (mapped.placed, mapped.rows) == (4, 7)


def test_cells_large_enough_hold_every_place_together(tmp_path: Path) -> None:
    relation, looked_up = _placed(root=tmp_path)

    mapped = gridded(relation=relation, on="postcode", places=looked_up, degrees=1.0)

    assert mapped.frame.rows() == [(51.5, -0.5, 4)]


@pytest.mark.parametrize("degrees", [0.0, -1.0])
def test_a_cell_of_no_size_is_refused(tmp_path: Path, degrees: float) -> None:
    relation, looked_up = _placed(root=tmp_path)

    with pytest.raises(GridError):
        gridded(relation=relation, on="postcode", places=looked_up, degrees=degrees)


def test_no_rows_place_none(tmp_path: Path) -> None:
    relation, looked_up = _placed(root=tmp_path)

    mapped = gridded(
        relation=relation.filter("price < 0"),
        on="postcode",
        places=looked_up,
        degrees=0.1,
    )

    assert mapped.frame.is_empty()
    assert (mapped.placed, mapped.rows) == (0, 0)

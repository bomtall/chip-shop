from typing import TYPE_CHECKING

import pytest

from fryer.store.exported import exported
from fryer.ui.areas import OUTLINES, REGIONS, areas_of
from fryer.ui.snapshot import Published, newest_snapshot, published
from tests.ui.house_prices_space import house_prices_space

if TYPE_CHECKING:
    from pathlib import Path


@pytest.fixture(scope="module")
def space(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return house_prices_space(folder=tmp_path_factory.mktemp("house_prices"))


def _outlines(*, space: Path) -> Published:
    found = exported(root=space)
    snapshot = newest_snapshot(exported=found)
    assert snapshot is not None
    outlines = published(root=space, exported=found, snapshot=snapshot, asset=REGIONS)
    assert outlines is not None
    return outlines


def test_each_area_is_read_with_its_code_name_and_outline(space: Path) -> None:
    areas = areas_of(root=space, boundaries=_outlines(space=space), key=OUTLINES)

    assert areas is not None
    # The example's regions, the first served with the directory example's code
    assert [area.code for area in areas] == [
        "E12999001",
        "E99000002",
        "E99000003",
        "E99000004",
        "E99000005",
    ]
    assert areas[0].name == "Synthetic Region A"
    assert {area.geometry["type"] for area in areas} == {"Polygon", "MultiPolygon"}


def test_a_key_not_published_has_no_areas(space: Path) -> None:
    assert areas_of(root=space, boundaries=_outlines(space=space), key="BFE") is None

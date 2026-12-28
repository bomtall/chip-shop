import struct

import pytest

from fryer.clean.wkb import wkb_of
from fryer.ui.shapes import ShapeError, geometry_of

SQUARE = [[[0.0, 50.0], [1.0, 50.0], [1.0, 51.0], [0.0, 50.0]]]
HOLED = [
    [[-3.0, 52.0], [-1.0, 52.0], [-1.0, 54.0], [-3.0, 52.0]],
    [[-2.5, 52.5], [-1.5, 52.5], [-1.5, 53.0], [-2.5, 52.5]],
]


@pytest.mark.parametrize(
    "geometry",
    [
        {"type": "Polygon", "coordinates": HOLED},
        {"type": "MultiPolygon", "coordinates": [SQUARE, HOLED]},
    ],
)
def test_a_boundary_reads_back_as_it_was_written(geometry: dict[str, object]) -> None:
    wkb = wkb_of(geometry=geometry)
    assert wkb is not None

    assert geometry_of(wkb=wkb, places=5) == geometry


def test_each_coordinate_is_rounded_to_the_places_asked() -> None:
    wkb = wkb_of(
        geometry={
            "type": "Polygon",
            "coordinates": [
                [[0.123456, 50.0], [1.0, 50.987654], [1.0, 51.0], [0.123456, 50.0]]
            ],
        }
    )
    assert wkb is not None

    geometry = geometry_of(wkb=wkb, places=2)

    assert geometry["coordinates"] == [
        [[0.12, 50.0], [1.0, 50.99], [1.0, 51.0], [0.12, 50.0]]
    ]


def test_a_shape_that_outlines_no_area_is_refused() -> None:
    wkb = wkb_of(geometry={"type": "Point", "coordinates": [0.0, 50.0]})
    assert wkb is not None

    with pytest.raises(ShapeError) as raised:
        geometry_of(wkb=wkb, places=5)

    assert "not a Point" in str(raised.value)


def test_several_polygons_holding_another_shape_are_refused() -> None:
    point = wkb_of(geometry={"type": "Point", "coordinates": [0.0, 50.0]})
    assert point is not None
    wkb = struct.pack("<BII", 1, 6, 1) + point

    with pytest.raises(ShapeError) as raised:
        geometry_of(wkb=wkb, places=5)

    assert "a MultiPolygon holds a Point, not a Polygon" in str(raised.value)


@pytest.mark.parametrize(
    ("wkb", "said"),
    [
        (struct.pack(">BI", 0, 3), "most significant byte first"),
        (struct.pack("<BI", 1, 7), "a shape numbered 7 is none fryer writes"),
    ],
)
def test_bytes_fryer_does_not_write_are_refused(wkb: bytes, said: str) -> None:
    with pytest.raises(ShapeError) as raised:
        geometry_of(wkb=wkb, places=5)

    assert said in str(raised.value)

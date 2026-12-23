import struct
from enum import StrEnum
from typing import TYPE_CHECKING

from fryer.clean.error import CleanError

if TYPE_CHECKING:
    from collections.abc import Mapping

# Every number written least significant byte first, as the first byte says
LITTLE_ENDIAN = 1
# A ring ends where it starts, so it needs three corners and the first again
RING_LEAST = 4
LINE_LEAST = 2
LONGITUDES = (-180.0, 180.0)
LATITUDES = (-90.0, 90.0)


class Shape(StrEnum):
    # GeoJSON's shapes, named as GeoJSON names them. A collection of shapes of
    # different kinds is left out, as no boundary is one
    POINT = "Point"
    LINE_STRING = "LineString"
    POLYGON = "Polygon"
    MULTI_POINT = "MultiPoint"
    MULTI_LINE_STRING = "MultiLineString"
    MULTI_POLYGON = "MultiPolygon"


# Each shape's number in WKB
CODES: Mapping[Shape, int] = {
    Shape.POINT: 1,
    Shape.LINE_STRING: 2,
    Shape.POLYGON: 3,
    Shape.MULTI_POINT: 4,
    Shape.MULTI_LINE_STRING: 5,
    Shape.MULTI_POLYGON: 6,
}
# What each of the many shapes is made of
MEMBERS: Mapping[Shape, Shape] = {
    Shape.MULTI_POINT: Shape.POINT,
    Shape.MULTI_LINE_STRING: Shape.LINE_STRING,
    Shape.MULTI_POLYGON: Shape.POLYGON,
}


def wkb_of(*, geometry: object) -> bytes | None:
    """Write a GeoJSON geometry as WKB, its coordinates exactly as JSON gave them.

    A feature without a shape has a geometry of null, and gives None.
    """
    if geometry is None:
        return None
    if not isinstance(geometry, dict):
        msg = "a feature's geometry is not a JSON object"
        raise CleanError(msg)
    kind = geometry.get("type")
    if not isinstance(kind, str) or kind not in Shape:
        msg = f"a feature's shape is {kind!r}, not one of {', '.join(Shape)}"
        raise CleanError(msg)
    return _encoded(shape=Shape(kind), coordinates=geometry.get("coordinates"))


def _encoded(*, shape: Shape, coordinates: object) -> bytes:
    head = struct.pack("<BI", LITTLE_ENDIAN, CODES[shape])
    match shape:
        case Shape.POINT:
            return head + _positions(positions=[coordinates], least=1)
        case Shape.LINE_STRING:
            return head + _line(positions=coordinates, least=LINE_LEAST)
        case Shape.POLYGON:
            return head + _polygon(rings=coordinates)
        case _:  # one of the many shapes, each member a whole shape in WKB
            members = _listed(value=coordinates, what=f"a {shape}", of="shapes")
            return (
                head
                + struct.pack("<I", len(members))
                + b"".join(
                    _encoded(shape=MEMBERS[shape], coordinates=member)
                    for member in members
                )
            )


def _polygon(*, rings: object) -> bytes:
    listed = _listed(value=rings, what="a polygon", of="rings")
    encoded = [_ring(positions=ring) for ring in listed]
    return struct.pack("<I", len(encoded)) + b"".join(encoded)


def _ring(*, positions: object) -> bytes:
    listed = _listed(value=positions, what="a ring", of="positions")
    if listed and listed[0] != listed[-1]:
        msg = "a polygon's ring does not end where it starts"
        raise CleanError(msg)
    return _line(positions=listed, least=RING_LEAST)


def _line(*, positions: object, least: int) -> bytes:
    listed = _listed(value=positions, what="a line or ring", of="positions")
    return struct.pack("<I", len(listed)) + _positions(positions=listed, least=least)


def _positions(*, positions: list[object], least: int) -> bytes:
    if len(positions) < least:
        msg = f"a line or ring has {len(positions)} positions, fewer than {least}"
        raise CleanError(msg)
    numbers = [number for each in positions for number in _position(value=each)]
    return struct.pack(f"<{len(numbers)}d", *numbers)


def _position(*, value: object) -> tuple[float, float]:
    match value:
        case [
            int() | float() as longitude,
            int() | float() as latitude,
        ] if not isinstance(longitude, bool) and not isinstance(latitude, bool):
            pass
        case _:
            msg = "a position is not two numbers, a longitude and a latitude"
            raise CleanError(msg)
    if not (
        _within(value=longitude, bounds=LONGITUDES)
        and _within(value=latitude, bounds=LATITUDES)
    ):
        msg = "a position is not a longitude and a latitude on WGS 84"
        raise CleanError(msg)
    return float(longitude), float(latitude)


def _within(*, value: float, bounds: tuple[float, float]) -> bool:
    # NaN and infinity are outside any bounds, as they compare
    low, high = bounds
    return low <= value <= high


def _listed(*, value: object, what: str, of: str) -> list[object]:
    if not isinstance(value, list):
        msg = f"{what} is not a list of {of}"
        raise CleanError(msg)
    return value

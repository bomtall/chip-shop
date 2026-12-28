import struct

from fryer.clean.wkb import CODES, LITTLE_ENDIAN, Shape

# A boundary's shape read back from the WKB fryer.clean.wkb wrote it as, to be
# drawn: a polygon, or several, each of rings of positions

type Ring = list[list[float]]
type Polygon = list[Ring]
# The head of every shape: its byte order and its number
_HEAD = struct.Struct("<BI")
_COUNT = struct.Struct("<I")
_POSITION = struct.Struct("<2d")


class ShapeError(Exception):
    pass


def geometry_of(*, wkb: bytes, places: int) -> dict[str, object]:
    # As GeoJSON writes a geometry, each coordinate rounded to places
    shape, at = _head(wkb=wkb, at=0)
    if shape is Shape.POLYGON:
        rings, _ = _polygon(wkb=wkb, at=at, places=places)
        return {"type": shape.value, "coordinates": rings}
    if shape is Shape.MULTI_POLYGON:
        (count,) = _COUNT.unpack_from(wkb, at)
        at += _COUNT.size
        polygons: list[Polygon] = []
        for _ in range(count):
            member, at = _head(wkb=wkb, at=at)
            if member is not Shape.POLYGON:
                msg = f"a {shape} holds a {member}, not a {Shape.POLYGON}"
                raise ShapeError(msg)
            rings, at = _polygon(wkb=wkb, at=at, places=places)
            polygons.append(rings)
        return {"type": shape.value, "coordinates": polygons}
    msg = f"a boundary is a {Shape.POLYGON} or a {Shape.MULTI_POLYGON}, not a {shape}"
    raise ShapeError(msg)


def _head(*, wkb: bytes, at: int) -> tuple[Shape, int]:
    order, code = _HEAD.unpack_from(wkb, at)
    if order != LITTLE_ENDIAN:
        msg = "a shape's numbers are written most significant byte first"
        raise ShapeError(msg)
    shape = next((shape for shape, number in CODES.items() if number == code), None)
    if shape is None:
        msg = f"a shape numbered {code} is none fryer writes"
        raise ShapeError(msg)
    return shape, at + _HEAD.size


def _polygon(*, wkb: bytes, at: int, places: int) -> tuple[Polygon, int]:
    (count,) = _COUNT.unpack_from(wkb, at)
    at += _COUNT.size
    rings: Polygon = []
    for _ in range(count):
        (positions,) = _COUNT.unpack_from(wkb, at)
        at += _COUNT.size
        ring: Ring = []
        for _ in range(positions):
            longitude, latitude = _POSITION.unpack_from(wkb, at)
            at += _POSITION.size
            ring.append([round(longitude, places), round(latitude, places)])
        rings.append(ring)
    return rings, at

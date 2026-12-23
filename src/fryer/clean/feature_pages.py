import json
from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.wkb import wkb_of

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from fryer.core.declaration import Table

# What a page and a feature may hold, as ArcGIS writes them. Anything else is
# refused, so a change in what the source sends is noticed, not dropped
PAGE_MEMBERS = frozenset({"type", "crs", "properties", "features"})
FEATURE_MEMBERS = frozenset({"type", "id", "geometry", "properties"})
# The one coordinate system a page may name: longitude and latitude on WGS 84,
# which arcgis_paged asks for and a shape's WKB is taken to be in
WGS84 = {"type": "name", "properties": {"name": "EPSG:4326"}}


def read_feature_pages(*, path: Path, table: Table) -> pl.LazyFrame:
    # One GeoJSON FeatureCollection to a line, as arcgis_paged keeps its pages.
    # Each property is read as text, for clean_table to cast as it does a text
    # file's fields, and each shape as WKB into the table's geometry column.
    # Read a page at a time, so no more than one page's JSON is held at once
    rows = _Rows(shape=_geometry_column(table=table))
    with path.open("rb") as file:
        for number, line in enumerate(file, start=1):
            for feature in _features(line=line, number=number):
                rows.add(feature=feature)
    return rows.frame().lazy()


def _geometry_column(*, table: Table) -> str:
    # A declaration is refused this as it loads, by fryer.core.fetch_pattern;
    # a build given a table some other way is refused it here, by name
    shapes = table.shapes()
    if not shapes:
        msg = "features have shapes, so the table needs a geometry column"
        raise CleanError(msg)
    return shapes[0]


def _features(*, line: bytes, number: int) -> Iterator[dict[str, object]]:
    try:
        page = json.loads(line, parse_constant=_refuse_constant)
    except ValueError as error:
        msg = f"page {number} is not JSON: {error}"
        raise CleanError(msg) from error
    if not isinstance(page, dict) or page.get("type") != "FeatureCollection":
        msg = f"page {number} is not a GeoJSON FeatureCollection"
        raise CleanError(msg)
    _refuse_members(found=page, allowed=PAGE_MEMBERS, what=f"page {number}")
    if page.get("crs", WGS84) != WGS84:
        msg = f"page {number} is not in longitude and latitude on WGS 84"
        raise CleanError(msg)
    features = page.get("features")
    if not isinstance(features, list):
        msg = f"page {number} has no list of features"
        raise CleanError(msg)
    for feature in features:
        if not isinstance(feature, dict) or feature.get("type") != "Feature":
            msg = f"page {number} holds what is not a GeoJSON Feature"
            raise CleanError(msg)
        _refuse_members(found=feature, allowed=FEATURE_MEMBERS, what="a feature")
        yield feature


def _refuse_constant(constant: str) -> object:
    # Python's reader takes NaN and Infinity, which JSON does not have
    msg = f"{constant} is not a JSON value"
    raise CleanError(msg)


def _refuse_members(
    *, found: dict[str, object], allowed: frozenset[str], what: str
) -> None:
    unknown = sorted(found.keys() - allowed)
    if unknown:
        msg = f"{what} holds {', '.join(unknown)}, which is not read"
        raise CleanError(msg)


class _Rows:
    # The features read so far, a list of values for each column. The
    # properties are named by the first feature, and every other must have them

    def __init__(self, *, shape: str) -> None:
        self._shape = shape
        self._columns: dict[str, list[str | None]] | None = None
        self._shapes: list[bytes | None] = []

    def add(self, *, feature: dict[str, object]) -> None:
        properties = feature.get("properties")
        if not isinstance(properties, dict):
            msg = "a feature's properties are not a JSON object"
            raise CleanError(msg)
        if self._columns is None:
            if self._shape in properties:
                msg = f"a property is named {self._shape}, as the geometry column is"
                raise CleanError(msg)
            self._columns = {name: [] for name in properties}
        if properties.keys() != self._columns.keys():
            msg = "a feature's properties are not those of the first feature"
            raise CleanError(msg)
        for name, value in properties.items():
            self._columns[name].append(_text(value=value))
        self._shapes.append(wkb_of(geometry=feature.get("geometry")))

    def frame(self) -> pl.DataFrame:
        if self._columns is None:
            msg = "the pages hold no features"
            raise CleanError(msg)
        return pl.DataFrame(
            {**self._columns, self._shape: self._shapes},
            schema={
                **dict.fromkeys(self._columns, pl.String),
                self._shape: pl.Binary,
            },
        )


def _text(*, value: object) -> str | None:
    # As JSON wrote it, so casting the text gives the value the source meant:
    # a float's repr is the shortest text that reads back as that float
    match value:
        case None:
            return None
        case bool():
            return "true" if value else "false"
        case str():
            return value
        case int():
            return str(value)
        case float():
            return repr(value)
        case _:
            msg = "a property holds a list or an object, not a value"
            raise CleanError(msg)

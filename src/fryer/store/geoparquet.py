from typing import TYPE_CHECKING, Literal

import polars as pl
from pydantic import ValidationError

from fryer.core.frozen import FrozenModel

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

# The key GeoParquet keeps its metadata under, in the Parquet file's own
GEO = "geo"
VERSION = "1.1.0"
WKB = "WKB"


class GeoColumn(FrozenModel):
    encoding: Literal["WKB"]
    # Empty, which GeoParquet reads as any shape, so it need not be worked out
    geometry_types: tuple[str, ...]
    # No crs, which GeoParquet reads as longitude and latitude on WGS 84


class GeoMetadata(FrozenModel):
    version: Literal["1.1.0"]
    primary_column: str
    columns: dict[str, GeoColumn]


class GeoParquetError(Exception):
    pass


def geo_metadata(*, schema: Mapping[str, pl.DataType]) -> dict[str, str] | None:
    """Describe a table's shapes in GeoParquet metadata; None if it has none.

    A binary column is a shape in WKB, in longitude and latitude on WGS 84, as
    that is the only binary a table holds; the metadata says so, so a reader
    of the file needs nothing of fryer to read its shapes.
    """
    shapes = [name for name, dtype in schema.items() if dtype == pl.Binary]
    if not shapes:
        return None
    metadata = GeoMetadata(
        version=VERSION,
        primary_column=shapes[0],
        columns={name: GeoColumn(encoding=WKB, geometry_types=()) for name in shapes},
    )
    return {GEO: metadata.model_dump_json()}


def shape_columns(*, path: Path) -> frozenset[str]:
    """Name the columns a Parquet file's GeoParquet metadata holds shapes in."""
    text = pl.read_parquet_metadata(path).get(GEO)
    if text is None:
        return frozenset()
    try:
        metadata = GeoMetadata.model_validate_json(text)
    except ValidationError as error:
        msg = f"{path} has GeoParquet metadata fryer does not write: {error}"
        raise GeoParquetError(msg) from error
    return frozenset(metadata.columns)

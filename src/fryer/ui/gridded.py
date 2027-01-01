from dataclasses import dataclass
from typing import TYPE_CHECKING

import polars as pl

from fryer.ui.binned import ROWS
from fryer.ui.relation import counted, fetched, quoted

if TYPE_CHECKING:
    import duckdb

# A map of a large asset's rows, counted in cells of a grid in the query, as
# the plan has a map aggregate when zoomed out: each row placed by a lookup
# giving its key, as a postcode, a latitude and longitude, as the postcode
# directory does, so a row of price paid, which names a postcode but no
# place, is mapped, and only the cells leave DuckDB


class GridError(Exception):
    pass


@dataclass(frozen=True, kw_only=True)
class Places:
    # A lookup of places by key, one row a key, and the columns it keeps
    # them in
    relation: duckdb.DuckDBPyRelation
    key: str
    latitude: str
    longitude: str


@dataclass(frozen=True, kw_only=True)
class Gridded:
    # latitude and longitude, the middle of each cell holding a row, and
    # rows; and how many of all the rows were placed, so a page can say how
    # many are not on the map
    frame: pl.DataFrame
    placed: int
    rows: int


def gridded(
    *, relation: duckdb.DuckDBPyRelation, on: str, places: Places, degrees: float
) -> Gridded:
    # Cells degrees of latitude and longitude a side. A row whose key the
    # lookup does not hold, or holds without a place, is left off the map
    if degrees <= 0:
        msg = f"a map's cells are more than 0 degrees a side, not {degrees}"
        raise GridError(msg)
    looked_up = (
        places.relation.select(
            f"{quoted(column=places.key)} AS place_key,"
            f" {quoted(column=places.latitude)} AS place_latitude,"
            f" {quoted(column=places.longitude)} AS place_longitude"
        )
        .filter("place_latitude IS NOT NULL AND place_longitude IS NOT NULL")
        .set_alias("places")
    )
    joined = relation.join(looked_up, f"{quoted(column=on)} = place_key", how="inner")
    cell = [
        f"floor(place_latitude / {degrees})::BIGINT",
        f"floor(place_longitude / {degrees})::BIGINT",
    ]
    cells = fetched(
        relation=joined.aggregate(
            f"(({cell[0]} + 0.5) * {degrees})::DOUBLE AS latitude,"
            f" (({cell[1]} + 0.5) * {degrees})::DOUBLE AS longitude,"
            f" count(*) AS {ROWS}",
            ", ".join(cell),
        ).order("latitude, longitude")
    )
    return Gridded(
        frame=cells,
        # Cast, as an answer of no rows is read with no type, whose sum is None
        placed=int(cells[ROWS].cast(pl.Int64).sum()),
        rows=counted(relation=relation),
    )

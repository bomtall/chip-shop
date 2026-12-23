import json
from typing import TYPE_CHECKING

import duckdb
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from fryer.clean.wkb import wkb_of
from fryer.store.content_hash import ContentHashError, parquet_hash
from fryer.store.disk import DiskStore
from fryer.store.geoparquet import GEO, geo_metadata, shape_columns
from fryer.store.lookup import ACCESS_CLASS
from fryer.store.memory import MemoryStore
from fryer.store.objects import DATA, ObjectStore

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.ids import ContentHash

SQUARE = [[0.5, 51.0], [1.5, 51.0], [1.5, 52.0], [0.5, 52.0], [0.5, 51.0]]
SHAPES = pl.DataFrame(
    {
        "code": ["b", "a", "c"],
        "outline": [
            wkb_of(geometry={"type": "Polygon", "coordinates": [SQUARE]}),
            wkb_of(geometry={"type": "Point", "coordinates": [-0.125, 51.5]}),
            None,
        ],
    },
    schema={"code": pl.String, "outline": pl.Binary},
)
# The hash of SHAPES. It changes only if the method changes, which changes the
# hash of every table with a shape, so it is a declaration
GOLDEN = "fabb94c4d7f31aac766818d2177a8a1a7a05a1b3d46fedee0db48adb9384f009"
WRITTEN = {
    "version": "1.1.0",
    "primary_column": "outline",
    "columns": {"outline": {"encoding": "WKB", "geometry_types": []}},
}


def _written(*, directory: Path, frame: pl.DataFrame, geo: object) -> Path:
    directory.mkdir(exist_ok=True)
    path = directory / "table.parquet"
    metadata = None if geo is None else {GEO: json.dumps(geo)}
    frame.write_parquet(path, metadata=metadata)
    return path


def _put(*, location: Path, frame: pl.DataFrame) -> ContentHash:
    return DiskStore(location=location).put_table(
        table=frame.lazy(), primary_key=["code"], digits={}
    )


def test_a_table_without_shapes_has_no_geoparquet_metadata() -> None:
    assert geo_metadata(schema=pl.Schema({"code": pl.String})) is None


def test_a_table_of_shapes_says_where_they_are_and_how_they_are_written() -> None:
    metadata = geo_metadata(schema=SHAPES.schema)

    assert metadata is not None
    assert json.loads(metadata[GEO]) == WRITTEN


def test_a_shape_round_trips_through_the_store(tmp_path: Path) -> None:
    store = DiskStore(location=tmp_path)

    content = _put(location=tmp_path, frame=SHAPES)

    assert content == GOLDEN
    assert_frame_equal(store.scan_object(content=content), SHAPES.lazy().sort("code"))


def test_a_stored_shape_is_geoparquet_any_reader_can_read(tmp_path: Path) -> None:
    content = _put(location=tmp_path, frame=SHAPES)
    path = tmp_path / ACCESS_CLASS / "objects" / content / DATA
    connection = duckdb.connect()
    # Read by DuckDB's own geometry, with no extension
    connection.execute("SET autoload_known_extensions = false")

    with connection:
        read = connection.execute(
            "SELECT code, typeof(outline), ST_AsText(outline)"
            " FROM read_parquet(?) ORDER BY code",
            [str(path)],
        ).fetchall()

    assert read == [
        ("a", "GEOMETRY('OGC:CRS84')", "POINT (-0.125 51.5)"),
        (
            "b",
            "GEOMETRY('OGC:CRS84')",
            "POLYGON ((0.5 51, 1.5 51, 1.5 52, 0.5 52, 0.5 51))",
        ),
        ("c", "GEOMETRY('OGC:CRS84')", None),
    ]
    assert shape_columns(path=path) == {"outline"}


def test_the_store_in_memory_hashes_shapes_as_the_store_on_disk(
    tmp_path: Path,
) -> None:
    held = MemoryStore().put_table(table=SHAPES.lazy(), primary_key=["code"], digits={})

    assert held == _put(location=tmp_path, frame=SHAPES)


def test_a_changed_byte_of_a_shape_changes_the_hash(tmp_path: Path) -> None:
    moved = SHAPES.with_columns(
        pl.when(pl.col("code") == "a")
        .then(wkb_of(geometry={"type": "Point", "coordinates": [-0.125, 51.25]}))
        .otherwise(pl.col("outline"))
        .alias("outline")
    )

    assert _put(location=tmp_path / "moved", frame=moved) != GOLDEN


def test_a_shape_in_the_store_reads_back_from_its_own_file(tmp_path: Path) -> None:
    store = ObjectStore(root=tmp_path / "open")

    content = store.put(table=SHAPES.lazy(), primary_key=["code"], digits={})

    path = tmp_path / "open" / "objects" / content / DATA
    assert parquet_hash(path=path, digits={}) == content


@pytest.mark.parametrize(
    ("frame", "geo", "expected"),
    [
        pytest.param(
            SHAPES,
            None,
            "outline is binary, which only a shape in GeoParquet may be",
            id="bytes not said to be a shape",
        ),
        pytest.param(
            SHAPES.with_columns(pl.lit("x").alias("outline")),
            WRITTEN,
            "GeoParquet names outline a shape, which is not a binary column",
            id="a shape said to be held as text",
        ),
        pytest.param(
            SHAPES,
            {
                **WRITTEN,
                "columns": {
                    "outline": {
                        "encoding": "WKB",
                        "geometry_types": [],
                        "crs": {"id": {"authority": "EPSG", "code": 27700}},
                    }
                },
            },
            "has GeoParquet metadata fryer does not write",
            id="another coordinate system",
        ),
    ],
)
def test_bytes_are_hashed_only_as_a_shape_fryer_wrote(
    tmp_path: Path, frame: pl.DataFrame, geo: object, expected: str
) -> None:
    path = _written(directory=tmp_path, frame=frame, geo=geo)

    with pytest.raises(ContentHashError) as raised:
        parquet_hash(path=path, digits={})

    assert expected in str(raised.value)

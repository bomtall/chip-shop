import duckdb
import pytest

from fryer.clean.error import CleanError
from fryer.clean.wkb import wkb_of

SQUARE = [[0.5, 51.0], [1.5, 51.0], [1.5, 52.0], [0.5, 52.0], [0.5, 51.0]]
HOLE = [[0.75, 51.25], [0.75, 51.75], [1.25, 51.75], [0.75, 51.25]]
ISLAND = [[-2, 50], [-1, 50], [-1, 50.5], [-2, 50]]
LINE = [[-0.125, 51.5], [0.1, 51.6], [0.3, 51.55]]


def _from_text(*, text: str) -> bytes:
    # DuckDB's own reading of the shape, as WKB, with no extension loaded
    connection = duckdb.connect()
    connection.execute("SET autoload_known_extensions = false")
    with connection:
        ((wkb,),) = connection.execute(
            "SELECT ST_AsWKB(CAST(? AS GEOMETRY))", [text]
        ).fetchall()
    return bytes(wkb)


@pytest.mark.parametrize(
    ("geometry", "text"),
    [
        pytest.param(
            {"type": "Point", "coordinates": [-0.125, 51.5]},
            "POINT (-0.125 51.5)",
            id="point",
        ),
        pytest.param(
            {"type": "LineString", "coordinates": LINE},
            "LINESTRING (-0.125 51.5, 0.1 51.6, 0.3 51.55)",
            id="line",
        ),
        pytest.param(
            {"type": "Polygon", "coordinates": [SQUARE, HOLE]},
            "POLYGON ((0.5 51, 1.5 51, 1.5 52, 0.5 52, 0.5 51),"
            " (0.75 51.25, 0.75 51.75, 1.25 51.75, 0.75 51.25))",
            id="polygon with a hole",
        ),
        pytest.param(
            {"type": "MultiPoint", "coordinates": [[-0.125, 51.5], [0.3, 51.55]]},
            "MULTIPOINT ((-0.125 51.5), (0.3 51.55))",
            id="points",
        ),
        pytest.param(
            {"type": "MultiLineString", "coordinates": [LINE, LINE[:2]]},
            "MULTILINESTRING ((-0.125 51.5, 0.1 51.6, 0.3 51.55),"
            " (-0.125 51.5, 0.1 51.6))",
            id="lines",
        ),
        pytest.param(
            {"type": "MultiPolygon", "coordinates": [[SQUARE], [ISLAND]]},
            "MULTIPOLYGON (((0.5 51, 1.5 51, 1.5 52, 0.5 52, 0.5 51)),"
            " ((-2 50, -1 50, -1 50.5, -2 50)))",
            id="polygons",
        ),
    ],
)
def test_each_shape_is_written_as_duckdb_reads_its_text(
    geometry: dict[str, object], text: str
) -> None:
    assert wkb_of(geometry=geometry) == _from_text(text=text)


def test_coordinates_are_kept_to_the_last_bit() -> None:
    # The nearest double to each, as JSON's reader gave it, and nothing rounded
    point = {"type": "Point", "coordinates": [-1.40111364934538, 55.011214741813]}

    assert wkb_of(geometry=point) == _from_text(
        text="POINT (-1.40111364934538 55.011214741813)"
    )


def test_a_feature_without_a_shape_has_none() -> None:
    assert wkb_of(geometry=None) is None


@pytest.mark.parametrize(
    ("geometry", "refusal"),
    [
        pytest.param([], "a feature's geometry is not a JSON object", id="a list"),
        pytest.param(
            {"type": "GeometryCollection", "geometries": []},
            "a feature's shape is 'GeometryCollection', not one of Point,",
            id="a collection",
        ),
        pytest.param(
            {"type": ["Point"], "coordinates": [0, 51]},
            "a feature's shape is ['Point']",
            id="a type that is not text",
        ),
        pytest.param(
            {"type": "Polygon", "coordinates": [[[0, 51], [1, 51], [1, 52], [0, 52]]]},
            "a polygon's ring does not end where it starts",
            id="an open ring",
        ),
        pytest.param(
            {"type": "Polygon", "coordinates": [[[0, 51], [1, 51], [0, 51]]]},
            "a line or ring has 3 positions, fewer than 4",
            id="a ring of a line",
        ),
        pytest.param(
            {"type": "LineString", "coordinates": [[0, 51]]},
            "a line or ring has 1 positions, fewer than 2",
            id="a line of a point",
        ),
        pytest.param(
            {"type": "Point", "coordinates": [0, 51, 12]},
            "a position is not two numbers",
            id="a height",
        ),
        pytest.param(
            {"type": "Point", "coordinates": [True, 51]},
            "a position is not two numbers",
            id="a flag",
        ),
        pytest.param(
            {"type": "Point", "coordinates": [0, False]},
            "a position is not two numbers",
            id="a flag second",
        ),
        pytest.param(
            {"type": "Point", "coordinates": ["0", "51"]},
            "a position is not two numbers",
            id="text",
        ),
        pytest.param(
            {"type": "Point", "coordinates": [431136.0, 437600.0]},
            "a position is not a longitude and a latitude on WGS 84",
            id="metres",
        ),
        pytest.param(
            {"type": "Point", "coordinates": [0, 91]},
            "a position is not a longitude and a latitude on WGS 84",
            id="past the pole",
        ),
        pytest.param(
            {"type": "Point", "coordinates": [float("nan"), 51]},
            "a position is not a longitude and a latitude on WGS 84",
            id="not a number",
        ),
        pytest.param(
            {"type": "Polygon", "coordinates": "none"},
            "a polygon is not a list of rings",
            id="rings that are not a list",
        ),
        pytest.param(
            {"type": "Polygon", "coordinates": [{}]},
            "a ring is not a list of positions",
            id="a ring that is not a list",
        ),
        pytest.param(
            {"type": "LineString"},
            "a line or ring is not a list of positions",
            id="no coordinates",
        ),
        pytest.param(
            {"type": "MultiPolygon", "coordinates": {}},
            "a MultiPolygon is not a list of shapes",
            id="many that are not a list",
        ),
    ],
)
def test_what_is_not_a_shape_fails_the_build(geometry: object, refusal: str) -> None:
    with pytest.raises(CleanError) as raised:
        wkb_of(geometry=geometry)

    assert refusal in str(raised.value)

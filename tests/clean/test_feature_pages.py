import json
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.clean.configured_features import build_features
from fryer.clean.error import CleanError
from fryer.clean.feature_pages import read_feature_pages
from fryer.clean.raw_key import RawKey
from fryer.clean.wkb import wkb_of
from fryer.core.declaration import Column, DType, Source, Table

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

POINT = {"type": "Point", "coordinates": [-0.125, 51.5]}
OTHER_POINT = {"type": "Point", "coordinates": [-1.5, 53.75]}
WGS84 = {"type": "name", "properties": {"name": "EPSG:4326"}}
TABLE = Table(
    primary_key=("code",),
    columns={
        "code": Column(dtype=DType.STR, source_name="CD"),
        "count": Column(dtype=DType.I64, source_name="N"),
        "share": Column(dtype=DType.F64, source_name="S", digits=17),
        "open": Column(dtype=DType.BOOL, source_name="OPEN"),
        "geometry": Column(dtype=DType.GEOMETRY),
    },
)


def _feature(
    *, code: str | None, geometry: object = POINT, **others: object
) -> dict[str, object]:
    properties = {"CD": code, "N": 3, "S": 8598788357.935318, "OPEN": True}
    return {
        "type": "Feature",
        "id": 1,
        "geometry": geometry,
        "properties": {**properties, **others},
    }


def _page(*features: object, **members: object) -> dict[str, object]:
    return {"type": "FeatureCollection", "features": list(features), **members}


def _written(*, tmp_path: Path, pages: Sequence[object]) -> Path:
    path = tmp_path / "pages.ndjson"
    lines = [json.dumps(page, separators=(",", ":")) + "\n" for page in pages]
    path.write_text("".join(lines), encoding="utf-8")
    return path


def _read(*, tmp_path: Path, pages: Sequence[object]) -> pl.DataFrame:
    path = _written(tmp_path=tmp_path, pages=pages)
    return read_feature_pages(path=path, table=TABLE).collect()


def test_each_feature_of_each_page_is_a_row(tmp_path: Path) -> None:
    pages = [
        _page(_feature(code="A"), _feature(code="B"), crs=WGS84),
        _page(_feature(code="C", geometry=OTHER_POINT)),
    ]

    read = _read(tmp_path=tmp_path, pages=pages)

    assert read.schema == pl.Schema(
        {
            "CD": pl.String,
            "N": pl.String,
            "S": pl.String,
            "OPEN": pl.String,
            "geometry": pl.Binary,
        }
    )
    assert read["CD"].to_list() == ["A", "B", "C"]
    assert read["geometry"].to_list() == [
        wkb_of(geometry=POINT),
        wkb_of(geometry=POINT),
        wkb_of(geometry=OTHER_POINT),
    ]


def test_each_value_is_read_as_the_text_json_wrote(tmp_path: Path) -> None:
    pages = [
        _page(
            _feature(code="A"),
            _feature(code=None, N=-12, S=1e20, OPEN=False, geometry=None),
        )
    ]

    read = _read(tmp_path=tmp_path, pages=pages)

    assert read.drop("geometry").rows() == [
        ("A", "3", "8598788357.935318", "true"),
        (None, "-12", "1e+20", "false"),
    ]
    assert read["geometry"].to_list() == [wkb_of(geometry=POINT), None]


def test_a_built_feature_holds_the_values_the_source_meant(tmp_path: Path) -> None:
    path = _written(tmp_path=tmp_path, pages=[_page(_feature(code="A"))])

    source = Source(
        fetch="arcgis_paged",
        url="https://services.example.org/{key}/FeatureServer/0/query",
        hosts=("services.example.org",),
        terms="Synthetic test data",
    )
    raw = RawKey(path=path, source=source, key="BUC", into=tmp_path)

    built = build_features(table=TABLE, raw=raw).collect()

    assert built.row(0, named=True) == {
        "code": "A",
        "count": 3,
        "share": 8598788357.935318,
        "open": True,
        "geometry": wkb_of(geometry=POINT),
    }


@pytest.mark.parametrize(
    ("line", "refusal"),
    [
        pytest.param(b'{"type": "Feature', "page 1 is not JSON", id="cut off"),
        pytest.param(b"\xff\xfe", "page 1 is not JSON", id="not text"),
        pytest.param(b"\n", "page 1 is not JSON", id="a blank line"),
        pytest.param(
            b'{"type":"FeatureCollection","features":[{"type":"Feature",'
            b'"properties":{"CD":NaN},"geometry":null}]}',
            "NaN is not a JSON value",
            id="not a number",
        ),
        pytest.param(
            b'{"type":"FeatureCollection","features":[],"features":[]}',
            "page 1 holds features twice",
            id="its features twice",
        ),
        pytest.param(
            b'{"type":"FeatureCollection","features":[{"type":"Feature",'
            b'"properties":{"CD":"A","CD":"B"},"geometry":null}]}',
            "page 1 holds CD twice",
            id="a property twice",
        ),
        pytest.param(
            b'{"type":"FeatureCollection","features":[{"type":"Feature",'
            b'"properties":{"S":-1e400},"geometry":null}]}',
            "-1e400 is too big for a float",
            id="too big",
        ),
        pytest.param(
            b'{"type":"FeatureCollection","features":[{"type":"Feature",'
            b'"properties":{"S":1e-400},"geometry":null}]}',
            "1e-400 is too small for a float",
            id="too small",
        ),
        pytest.param(b"[]", "page 1 is not a GeoJSON FeatureCollection", id="a list"),
        pytest.param(
            b'{"type":"Feature"}',
            "page 1 is not a GeoJSON FeatureCollection",
            id="a feature",
        ),
    ],
)
def test_a_page_that_is_not_geojson_fails_the_build(
    tmp_path: Path, line: bytes, refusal: str
) -> None:
    path = tmp_path / "pages.ndjson"
    path.write_bytes(line)

    with pytest.raises(CleanError) as raised:
        read_feature_pages(path=path, table=TABLE)

    assert refusal in str(raised.value)


@pytest.mark.parametrize(
    ("page", "refusal"),
    [
        pytest.param(
            _page(_feature(code="A"), bbox=[0, 0, 1, 1]),
            "page 2 holds bbox, which is not read",
            id="a member of a page",
        ),
        pytest.param(
            _page(
                _feature(code="A"),
                crs={"type": "name", "properties": {"name": "EPSG:27700"}},
            ),
            "page 2 is not in longitude and latitude on WGS 84",
            id="another grid",
        ),
        pytest.param(
            {"type": "FeatureCollection", "features": {}},
            "page 2 has no list of features",
            id="no list",
        ),
        pytest.param(
            _page({"type": "Point", "coordinates": [0, 51]}),
            "page 2 holds what is not a GeoJSON Feature",
            id="a shape",
        ),
        pytest.param(
            _page({**_feature(code="A"), "bbox": [0, 0, 1, 1]}),
            "a feature holds bbox, which is not read",
            id="a member of a feature",
        ),
        pytest.param(
            _page({**_feature(code="A"), "properties": []}),
            "a feature's properties are not a JSON object",
            id="properties that are not an object",
        ),
        pytest.param(
            _page(_feature(code="A", NAME="a")),
            "a feature's properties are not those of the first feature",
            id="a property more",
        ),
        pytest.param(
            _page(_feature(code="A", S=[1.5])),
            "a property holds a list or an object, not a value",
            id="a list for a value",
        ),
        pytest.param(
            _page(_feature(code="A", geometry={"type": "Point"})),
            "a position is not two numbers",
            id="a shape that is not one",
        ),
    ],
)
def test_a_page_not_as_arcgis_writes_one_fails_the_build(
    tmp_path: Path, page: dict[str, object], refusal: str
) -> None:
    pages: list[object] = [_page(_feature(code="Z")), page]

    with pytest.raises(CleanError) as raised:
        _read(tmp_path=tmp_path, pages=pages)

    assert refusal in str(raised.value)


def test_pages_without_features_fail_the_build(tmp_path: Path) -> None:
    with pytest.raises(CleanError) as raised:
        _read(tmp_path=tmp_path, pages=[_page(), _page()])

    assert "the pages hold no features" in str(raised.value)


def test_features_without_properties_are_rows_of_their_shapes(
    tmp_path: Path,
) -> None:
    bare = [
        {"type": "Feature", "geometry": geometry, "properties": {}}
        for geometry in (POINT, OTHER_POINT)
    ]

    read = _read(tmp_path=tmp_path, pages=[_page(*bare)])

    assert read.to_dict(as_series=False) == {
        "geometry": [wkb_of(geometry=POINT), wkb_of(geometry=OTHER_POINT)]
    }


def test_a_property_named_as_the_geometry_column_fails_the_build(
    tmp_path: Path,
) -> None:
    feature = _feature(code="A")
    named = {**feature, "properties": {"geometry": "x"}}

    with pytest.raises(CleanError) as raised:
        _read(tmp_path=tmp_path, pages=[_page(named)])

    assert "a property is named geometry, as the geometry column is" in str(
        raised.value
    )


def test_a_table_without_a_geometry_column_has_nowhere_for_the_shapes(
    tmp_path: Path,
) -> None:
    path = _written(tmp_path=tmp_path, pages=[_page(_feature(code="A"))])
    flat = Table(primary_key=("code",), columns={"code": Column(dtype=DType.STR)})

    with pytest.raises(CleanError) as raised:
        read_feature_pages(path=path, table=flat)

    assert "features have shapes, so the table needs a geometry column" in str(
        raised.value
    )


def test_a_zero_written_with_an_exponent_is_still_zero(tmp_path: Path) -> None:
    path = tmp_path / "pages.ndjson"
    path.write_bytes(
        b'{"type":"FeatureCollection","features":[{"type":"Feature",'
        b'"properties":{"S":0.0e-400},"geometry":null}]}\n'
    )

    read = read_feature_pages(path=path, table=TABLE).collect()

    assert read["S"].to_list() == ["0.0"]

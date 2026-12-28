import json
from typing import TYPE_CHECKING

import pytest

from fryer.clean.configured_gho import build_gho
from fryer.clean.error import CleanError
from fryer.clean.gho_answers import read_gho_answers
from fryer.clean.raw_key import RawKey
from fryer.core.declaration import Column, DType, Source, Table

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

CONTEXT = "https://api.example.org/api/$metadata#XX_SYN_0001"
TABLE = Table(
    primary_key=("location_code", "year"),
    columns={
        "location_code": Column(dtype=DType.STR, source_name="SpatialDim"),
        "year": Column(dtype=DType.I64, source_name="TimeDim"),
        "value": Column(dtype=DType.F64, digits=15, source_name="NumericValue"),
    },
)


def _record(*, place: str, value: object) -> dict[str, object]:
    return {"SpatialDim": place, "TimeDim": 2025, "NumericValue": value}


def _answer(*, records: list[object]) -> dict[str, object]:
    return {"@odata.context": CONTEXT, "@odata.count": len(records), "value": records}


def _written(*, tmp_path: Path, answers: Sequence[object]) -> Path:
    path = tmp_path / "answer.ndjson"
    lines = [json.dumps(each, separators=(",", ":")) + "\n" for each in answers]
    path.write_text("".join(lines), encoding="utf-8")
    return path


def test_the_records_of_every_answer_are_read_in_order(tmp_path: Path) -> None:
    answers = [
        _answer(
            records=[_record(place="QMA", value=1.5), _record(place="QNB", value=0)]
        ),
        _answer(records=[_record(place="QPC", value=None)]),
    ]

    read = read_gho_answers(path=_written(tmp_path=tmp_path, answers=answers))

    assert read.collect().rows() == [
        ("QMA", "2025", "1.5"),
        ("QNB", "2025", "0"),
        ("QPC", "2025", None),
    ]


def test_a_built_record_holds_the_values_the_source_meant(tmp_path: Path) -> None:
    # As WHO writes a number, with nine decimals, even a whole one
    path = tmp_path / "answer.ndjson"
    path.write_text(
        f'{{"@odata.context":"{CONTEXT}","@odata.count":1,"value":'
        '[{"SpatialDim":"QMA","TimeDim":2025,"NumericValue":43.000000000}]}\n',
        encoding="utf-8",
    )
    source = Source(
        fetch="gho_odata",
        url="https://api.example.org/api/{key}",
        hosts=("api.example.org",),
        terms="Synthetic test data",
    )
    raw = RawKey(path=path, source=source, key="XX_SYN_0001", into=tmp_path)

    built = build_gho(table=TABLE, raw=raw).collect()

    assert built.row(0, named=True) == {
        "location_code": "QMA",
        "year": 2025,
        "value": 43.0,
    }


@pytest.mark.parametrize(
    ("line", "refusal"),
    [
        pytest.param(b'{"value":[{"SpatialDim"', "page 2 is not JSON", id="cut off"),
        pytest.param(b"\n", "page 2 is not JSON", id="a blank line"),
        pytest.param(
            b'{"@odata.count":1,"value":[{"NumericValue":NaN}]}',
            "NaN is not a JSON value",
            id="not a number",
        ),
        pytest.param(
            b'{"@odata.count":2,"value":[{"SpatialDim":"QMA"}],'
            b'"value":[{"SpatialDim":"QMA"},{"SpatialDim":"QNB"}]}',
            "page 2 holds value twice",
            id="its records twice",
        ),
        pytest.param(
            b'{"@odata.count":1,"value":[{"NumericValue":1E400}]}',
            "1E400 is too big for a float",
            id="too big",
        ),
        pytest.param(
            b'{"@odata.count":1,"value":[{"NumericValue":2.5e-999}]}',
            "2.5e-999 is too small for a float",
            id="too small",
        ),
        pytest.param(
            b'{"@odata.count":2,"value":[{"SpatialDim":"QMA"}]}',
            "page 2 holds 1 records, where it counts 2",
            id="short of its count",
        ),
        pytest.param(
            b'{"value":[{"SpatialDim":"QMA"}]}',
            "page 2 is not what the GHO's OData API answers",
            id="not counted",
        ),
        pytest.param(
            b'{"@odata.count":"1","value":[{"SpatialDim":"QMA"}]}',
            "page 2 is not what the GHO's OData API answers",
            id="counted as text",
        ),
        pytest.param(
            b'{"error":{"code":"","message":"No such entity set"}}',
            "page 2 is not what the GHO's OData API answers",
            id="an error",
        ),
        pytest.param(
            b'[{"SpatialDim":"QMA"}]',
            "page 2 is not what the GHO's OData API answers",
            id="a list",
        ),
    ],
)
def test_an_answer_not_as_the_gho_writes_one_fails_the_build(
    tmp_path: Path, line: bytes, refusal: str
) -> None:
    path = _written(
        tmp_path=tmp_path, answers=[_answer(records=[_record(place="QMA", value=1)])]
    )
    path.write_bytes(path.read_bytes() + line)

    with pytest.raises(CleanError) as raised:
        read_gho_answers(path=path)

    assert refusal in str(raised.value)


def test_an_answer_without_records_fails_the_build(tmp_path: Path) -> None:
    path = _written(tmp_path=tmp_path, answers=[_answer(records=[])])

    with pytest.raises(CleanError) as raised:
        read_gho_answers(path=path)

    assert "the pages hold no records" in str(raised.value)

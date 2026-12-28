import json
from typing import TYPE_CHECKING

import pytest

from fryer.clean.configured_world_bank import build_world_bank
from fryer.clean.error import CleanError
from fryer.clean.raw_key import RawKey
from fryer.clean.world_bank_pages import read_world_bank_pages
from fryer.core.declaration import Column, DType, Source, Table

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

METADATA = {"page": 1, "pages": 2, "per_page": 2, "total": 3}
TABLE = Table(
    primary_key=("economy_code", "year"),
    columns={
        "economy_code": Column(dtype=DType.STR, source_name="country.id"),
        "year": Column(dtype=DType.I64, source_name="date"),
        "value": Column(dtype=DType.F64, digits=15),
    },
)


def _record(*, economy: str, value: object) -> dict[str, object]:
    return {"country": {"id": economy}, "date": "2025", "value": value}


def _written(*, tmp_path: Path, pages: Sequence[object]) -> Path:
    path = tmp_path / "pages.ndjson"
    lines = [json.dumps(page, separators=(",", ":")) + "\n" for page in pages]
    path.write_text("".join(lines), encoding="utf-8")
    return path


def test_the_records_of_every_page_are_read_in_order(tmp_path: Path) -> None:
    pages = [
        [METADATA, [_record(economy="QM", value=1.5), _record(economy="QN", value=0)]],
        [{**METADATA, "page": 2}, [_record(economy="QP", value=None)]],
    ]

    read = read_world_bank_pages(path=_written(tmp_path=tmp_path, pages=pages))

    assert read.collect().rows() == [
        ("QM", "2025", "1.5"),
        ("QN", "2025", "0"),
        ("QP", "2025", None),
    ]


def test_a_built_record_holds_the_values_the_source_meant(tmp_path: Path) -> None:
    path = _written(
        tmp_path=tmp_path,
        pages=[[METADATA, [_record(economy="QM", value=43)]]],
    )
    source = Source(
        fetch="world_bank_paged",
        url="https://api.example.org/v2/country/all/indicator/{key}",
        hosts=("api.example.org",),
        terms="Synthetic test data",
    )
    raw = RawKey(path=path, source=source, key="XX.SYN.TOTL", into=tmp_path)

    built = build_world_bank(table=TABLE, raw=raw).collect()

    # A whole number written without its point is still a float
    assert built.row(0, named=True) == {
        "economy_code": "QM",
        "year": 2025,
        "value": 43.0,
    }


@pytest.mark.parametrize(
    ("line", "refusal"),
    [
        pytest.param(b'[{"page":1},[{"country"', "page 2 is not JSON", id="cut off"),
        pytest.param(b"\n", "page 2 is not JSON", id="a blank line"),
        pytest.param(
            b'[{"page":1},[{"value":NaN}]]',
            "NaN is not a JSON value",
            id="not a number",
        ),
        pytest.param(
            b'[{"page":1},[{"date":"2025","value":"1","value":"2"}]]',
            "page 2 holds value twice",
            id="a field twice",
        ),
        pytest.param(
            b'[{"page":1},[{"date":"2025","value":1e400}]]',
            "1e400 is too big for a float",
            id="too big",
        ),
        pytest.param(
            b'[{"page":1},[{"date":"2025","value":-1e-400}]]',
            "-1e-400 is too small for a float",
            id="too small",
        ),
        pytest.param(
            b'[{"message":[{"id":"120"}]}]',
            "page 2 is not what the World Bank writes",
            id="an error",
        ),
        pytest.param(b"[[], []]", "page 2 is not what the World Bank writes", id="no"),
        pytest.param(
            b'[{"page":1},null]',
            "page 2 is not what the World Bank writes",
            id="no records",
        ),
        pytest.param(
            b'{"page":1}', "page 2 is not what the World Bank writes", id="an object"
        ),
    ],
)
def test_a_page_not_as_the_world_bank_writes_one_fails_the_build(
    tmp_path: Path, line: bytes, refusal: str
) -> None:
    path = _written(
        tmp_path=tmp_path, pages=[[METADATA, [_record(economy="QM", value=1)]]]
    )
    path.write_bytes(path.read_bytes() + line)

    with pytest.raises(CleanError) as raised:
        read_world_bank_pages(path=path)

    assert refusal in str(raised.value)


def test_pages_without_records_fail_the_build(tmp_path: Path) -> None:
    path = _written(tmp_path=tmp_path, pages=[[METADATA, []]])

    with pytest.raises(CleanError) as raised:
        read_world_bank_pages(path=path)

    assert "the pages hold no records" in str(raised.value)

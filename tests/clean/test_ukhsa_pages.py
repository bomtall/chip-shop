import datetime as dt
import json
from typing import TYPE_CHECKING

import pytest

from fryer.clean.configured_ukhsa import build_ukhsa
from fryer.clean.error import CleanError
from fryer.clean.raw_key import RawKey
from fryer.clean.ukhsa_pages import read_ukhsa_pages
from fryer.core.declaration import Column, DType, Source, Table

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

SERIES = "https://api.example.org/metrics/synthetic_rateByWeek"
TABLE = Table(
    primary_key=("age", "date"),
    columns={
        "age": Column(dtype=DType.STR),
        "date": Column(dtype=DType.DATE),
        "metric_value": Column(dtype=DType.F64, digits=15),
        "in_reporting_delay_period": Column(dtype=DType.BOOL),
    },
)


def _record(*, date: str, value: object, delay: bool = False) -> dict[str, object]:
    return {
        "age": "all",
        "date": date,
        "metric_value": value,
        "in_reporting_delay_period": delay,
    }


def _link(*, page: int) -> str:
    named = "" if page == 1 else f"page={page}&"
    return f"{SERIES}?format=json&{named}page_size=2"


def _page(
    *, number: int, pages: int, count: int, records: list[object]
) -> dict[str, object]:
    return {
        "count": count,
        "next": _link(page=number + 1) if number < pages else None,
        "previous": _link(page=number - 1) if number > 1 else None,
        "results": records,
    }


def _written(*, tmp_path: Path, pages: Sequence[object]) -> Path:
    path = tmp_path / "pages.ndjson"
    lines = [json.dumps(page, separators=(",", ":")) + "\n" for page in pages]
    path.write_text("".join(lines), encoding="utf-8")
    return path


THREE = [
    _page(
        number=1,
        pages=2,
        count=3,
        records=[
            _record(date="2026-11-30", value=1.5),
            _record(date="2026-12-07", value=0),
        ],
    ),
    _page(
        number=2,
        pages=2,
        count=3,
        records=[_record(date="2026-12-14", value=None, delay=True)],
    ),
]


def test_the_records_of_every_page_are_read_in_order(tmp_path: Path) -> None:
    read = read_ukhsa_pages(path=_written(tmp_path=tmp_path, pages=THREE))

    assert read.collect().rows() == [
        ("all", "2026-11-30", "1.5", "false"),
        ("all", "2026-12-07", "0", "false"),
        ("all", "2026-12-14", None, "true"),
    ]


def test_a_built_record_holds_the_values_the_source_meant(tmp_path: Path) -> None:
    source = Source(
        fetch="ukhsa_paged",
        url="https://api.example.org/metrics/{key}",
        hosts=("api.example.org",),
        terms="Synthetic test data",
    )
    raw = RawKey(
        path=_written(tmp_path=tmp_path, pages=THREE),
        source=source,
        key="synthetic_rateByWeek",
        into=tmp_path,
    )

    built = build_ukhsa(table=TABLE, raw=raw).collect()

    # A whole number written without its point is still a float
    assert built.rows(named=True) == [
        {
            "age": "all",
            "date": dt.date(2026, 11, 30),
            "metric_value": 1.5,
            "in_reporting_delay_period": False,
        },
        {
            "age": "all",
            "date": dt.date(2026, 12, 7),
            "metric_value": 0.0,
            "in_reporting_delay_period": False,
        },
        {
            "age": "all",
            "date": dt.date(2026, 12, 14),
            "metric_value": None,
            "in_reporting_delay_period": True,
        },
    ]


def _lines(*pages: object) -> bytes:
    return b"".join(json.dumps(page).encode() + b"\n" for page in pages)


@pytest.mark.parametrize(
    ("written", "refusal"),
    [
        pytest.param(
            _lines(THREE[0])[:-20] + b"\n" + _lines(THREE[1]),
            "page 1 is not JSON",
            id="cut off",
        ),
        pytest.param(_lines(THREE[0]) + b"\n", "page 2 is not JSON", id="a blank line"),
        pytest.param(
            _lines(THREE[0], THREE[1]).replace(b"1.5", b"NaN"),
            "NaN is not a JSON value",
            id="not a number",
        ),
        pytest.param(
            _lines(THREE[0], {"detail": "Invalid page."}),
            "page 2 is not a page of the UKHSA's API",
            id="the answer to a page past the last",
        ),
        pytest.param(
            _lines(THREE[0], [THREE[1]]),
            "page 2 is not a page of the UKHSA's API",
            id="an array",
        ),
        pytest.param(
            _lines(THREE[0], {**THREE[1], "detail": ""}),
            "page 2 does not say what page it is as the UKHSA's API does",
            id="a member more",
        ),
        pytest.param(
            _lines(THREE[1], THREE[0]),
            "page 1 links to no page as its next page, where it is page 1 of 2",
            id="out of order",
        ),
        pytest.param(
            _lines(THREE[0], THREE[0], THREE[1]),
            "page 2 links to page 2 as its next page, where it is page 2 of 3",
            id="a page twice",
        ),
        pytest.param(
            _lines(THREE[0]),
            "page 1 links to page 2 as its next page, where it is page 1 of 1",
            id="the last page missing",
        ),
        pytest.param(
            _lines({**THREE[0], "count": 4}, {**THREE[1], "count": 4}),
            "the pages hold 3 records, where they say the series holds 4",
            id="fewer records than the count",
        ),
        pytest.param(
            _lines({**THREE[0], "count": 2}, THREE[1]),
            "the pages hold 3 records, where they say the series holds 2, 3",
            id="pages of two counts",
        ),
    ],
)
def test_pages_not_as_the_api_answered_them_fail_the_build(
    tmp_path: Path, written: bytes, refusal: str
) -> None:
    path = tmp_path / "pages.ndjson"
    path.write_bytes(written)

    with pytest.raises(CleanError) as raised:
        read_ukhsa_pages(path=path)

    assert refusal in str(raised.value)


@pytest.mark.parametrize(
    "written",
    [
        pytest.param(b"", id="no pages"),
        pytest.param(
            _lines(_page(number=1, pages=1, count=0, records=[])),
            id="the answer for a metric the API does not have",
        ),
    ],
)
def test_pages_without_records_fail_the_build(tmp_path: Path, written: bytes) -> None:
    path = tmp_path / "pages.ndjson"
    path.write_bytes(written)

    with pytest.raises(CleanError) as raised:
        read_ukhsa_pages(path=path)

    assert "the pages hold no records" in str(raised.value)

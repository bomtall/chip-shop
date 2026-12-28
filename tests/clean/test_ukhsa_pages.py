import datetime as dt
from typing import TYPE_CHECKING

import pytest

from fryer.clean.configured_ukhsa import build_ukhsa
from fryer.clean.error import CleanError
from fryer.clean.raw_key import RawKey
from fryer.clean.ukhsa_pages import read_ukhsa_pages
from fryer.core.declaration import Column, DType, Source, Table
from tests.core.ukhsa_pages import HOST, METRIC, lines, links_of, page_of

if TYPE_CHECKING:
    from pathlib import Path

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


def _written(*, tmp_path: Path, written: bytes) -> Path:
    path = tmp_path / "pages.ndjson"
    path.write_bytes(written)
    return path


THREE = [
    page_of(
        links=links_of(page=1, pages=2, count=3),
        records=[
            _record(date="2026-11-30", value=1.5),
            _record(date="2026-12-07", value=0),
        ],
    ),
    page_of(
        links=links_of(page=2, pages=2, count=3),
        records=[_record(date="2026-12-14", value=None, delay=True)],
    ),
]


def test_the_records_of_every_page_are_read_in_order(tmp_path: Path) -> None:
    read = read_ukhsa_pages(
        path=_written(tmp_path=tmp_path, written=lines(pages=THREE))
    )

    assert read.collect().rows() == [
        ("all", "2026-11-30", "1.5", "false"),
        ("all", "2026-12-07", "0", "false"),
        ("all", "2026-12-14", None, "true"),
    ]


def test_a_built_record_holds_the_values_the_source_meant(tmp_path: Path) -> None:
    source = Source(
        fetch="ukhsa_paged",
        url=f"https://{HOST}/metrics/{{key}}",
        hosts=(HOST,),
        terms="Synthetic test data",
    )
    raw = RawKey(
        path=_written(tmp_path=tmp_path, written=lines(pages=THREE)),
        source=source,
        key=METRIC,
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


@pytest.mark.parametrize(
    ("written", "refusal"),
    [
        pytest.param(
            lines(pages=[THREE[0]])[:-20] + b"\n" + lines(pages=[THREE[1]]),
            "page 1 is not JSON",
            id="cut off",
        ),
        pytest.param(
            lines(pages=[THREE[0]]) + b"\n", "page 2 is not JSON", id="a blank line"
        ),
        pytest.param(
            lines(pages=[THREE[0], THREE[1]]).replace(b"1.5", b"NaN"),
            "NaN is not a JSON value",
            id="not a number",
        ),
        pytest.param(
            lines(pages=[THREE[0], {"detail": "Invalid page."}]),
            "page 2 is not a page of the UKHSA's API",
            id="the answer to a page past the last",
        ),
        pytest.param(
            lines(pages=[THREE[0], [THREE[1]]]),
            "page 2 is not a page of the UKHSA's API",
            id="an array",
        ),
        pytest.param(
            lines(pages=[THREE[0], {**THREE[1], "detail": ""}]),
            "page 2 does not say what page it is as the UKHSA's API does",
            id="a member more",
        ),
        pytest.param(
            lines(pages=[THREE[1], THREE[0]]),
            "page 1 links to no page as its next page, where it is page 1 of 2",
            id="out of order",
        ),
        pytest.param(
            lines(pages=[THREE[0], THREE[0], THREE[1]]),
            "page 2 links to page 2 as its next page, where it is page 2 of 3",
            id="a page twice",
        ),
        pytest.param(
            lines(pages=[THREE[0]]),
            "page 1 links to page 2 as its next page, where it is page 1 of 1",
            id="the last page missing",
        ),
        pytest.param(
            lines(pages=[{**THREE[0], "count": 4}, {**THREE[1], "count": 4}]),
            "the pages hold 3 records, where they say the series holds 4",
            id="fewer records than the count",
        ),
        pytest.param(
            lines(pages=[{**THREE[0], "count": 2}, THREE[1]]),
            "the pages hold 3 records, where they say the series holds 2, 3",
            id="pages of two counts",
        ),
    ],
)
def test_pages_not_as_the_api_answered_them_fail_the_build(
    tmp_path: Path, written: bytes, refusal: str
) -> None:
    with pytest.raises(CleanError) as raised:
        read_ukhsa_pages(path=_written(tmp_path=tmp_path, written=written))

    assert refusal in str(raised.value)


@pytest.mark.parametrize(
    "written",
    [
        pytest.param(b"", id="no pages"),
        pytest.param(
            lines(
                pages=[page_of(links=links_of(page=1, pages=1, count=0), records=[])]
            ),
            id="the answer for a metric the API does not have",
        ),
    ],
)
def test_pages_without_records_fail_the_build(tmp_path: Path, written: bytes) -> None:
    with pytest.raises(CleanError) as raised:
        read_ukhsa_pages(path=_written(tmp_path=tmp_path, written=written))

    assert "the pages hold no records" in str(raised.value)

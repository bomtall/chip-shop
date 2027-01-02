from datetime import date
from typing import TYPE_CHECKING

import pytest

from fryer.clean.configured_publications import build_publications
from fryer.clean.error import CleanError
from fryer.clean.raw_key import RawKey
from fryer.core.declaration import REPEAT, Column, DType, Source, Table

if TYPE_CHECKING:
    from pathlib import Path

    import polars as pl

SOURCE = Source(
    fetch="http_publications",
    hosts=("www.example.org",),
    terms="Synthetic test data",
)
TEXT = Column(dtype=DType.STR)
COUNT = Column(dtype=DType.I64)
COUNTED = {"code": TEXT, "count": COUNT}
# What the key says of its file, read into columns of the table's own names
SAID = {
    "quarter": Column(dtype=DType.DATE, source_name="key_period"),
    "revised_on": Column(dtype=DType.DATE, source_name="key_revised_on"),
}
HEADED = Table(primary_key=("code",), header_row=True, columns=COUNTED | SAID)
ROWS = b"code,count\n0A1,12\n0C3,7\n"
REVISION = "2025-Q3-revised-2026-02-12"


def _built(*, table: Table, data: bytes, key: str, tmp_path: Path) -> pl.DataFrame:
    raw = tmp_path / "file.csv"
    raw.write_bytes(data)
    return build_publications(
        table=table, raw=RawKey(path=raw, source=SOURCE, key=key, into=tmp_path)
    ).collect()


def _refusal(*, table: Table, data: bytes, key: str, tmp_path: Path) -> str:
    with pytest.raises(CleanError) as raised:
        _built(table=table, data=data, key=key, tmp_path=tmp_path)
    return str(raised.value)


def test_a_quarters_first_file_is_given_its_quarter_and_no_day_revised(
    tmp_path: Path,
) -> None:
    built = _built(table=HEADED, data=ROWS, key="2025-Q3", tmp_path=tmp_path)

    assert built.rows() == [
        ("0A1", 12, date(2025, 7, 1), None),
        ("0C3", 7, date(2025, 7, 1), None),
    ]


def test_a_revision_is_given_its_quarter_and_the_day_it_was_published(
    tmp_path: Path,
) -> None:
    built = _built(table=HEADED, data=ROWS, key=REVISION, tmp_path=tmp_path)

    assert built.select("quarter", "revised_on").unique().rows() == [
        (date(2025, 7, 1), date(2026, 2, 12))
    ]


def test_a_file_without_a_header_row_is_read_by_the_fields_it_has(
    tmp_path: Path,
) -> None:
    unheaded = Table(primary_key=("code",), columns=COUNTED | SAID)

    built = _built(
        table=unheaded, data=b"0A1,12\n0C3,7\n", key=REVISION, tmp_path=tmp_path
    )

    assert built.select("code", "count").rows() == [("0A1", 12), ("0C3", 7)]


def test_a_file_that_repeats_a_key_has_its_rows_numbered(tmp_path: Path) -> None:
    repeating = Table(
        primary_key=("code",),
        header_row=True,
        repeats_keys=True,
        columns=COUNTED | SAID,
    )

    built = _built(
        table=repeating, data=ROWS + b"0A1,12\n", key="2025-Q3", tmp_path=tmp_path
    )

    assert built.select("code", REPEAT).rows() == [("0A1", 1), ("0C3", 1), ("0A1", 2)]


def test_only_what_the_table_declares_is_added(tmp_path: Path) -> None:
    revised = Table(
        primary_key=("code",),
        header_row=True,
        columns={**COUNTED, "revised_on": SAID["revised_on"]},
    )

    built = _built(table=revised, data=ROWS, key=REVISION, tmp_path=tmp_path)

    assert built.columns == ["code", "count", "revised_on"]


def test_a_file_with_a_column_the_reader_adds_is_refused(tmp_path: Path) -> None:
    data = b"code,count,key_revised_on\n0A1,12,2026-02-12\n"

    problem = _refusal(table=HEADED, data=data, key=REVISION, tmp_path=tmp_path)

    assert "the file has a column key_revised_on, a name the reader adds" in problem


def test_a_key_of_no_publication_is_refused(tmp_path: Path) -> None:
    problem = _refusal(
        table=HEADED, data=ROWS, key="2025-Q3-revised", tmp_path=tmp_path
    )

    assert "'2025-Q3-revised' is not a publication of a period" in problem


# A file in sections, as NHS England's VTE risk assessment to 2019-20 holds its
# acute trusts apart from its independent providers, each section's rows
# read once for each of its periods
IN_SECTIONS = Source(
    fetch="http_publications",
    hosts=("www.example.org",),
    terms="Synthetic test data",
    params={"sections": "Trusts; Others", "section_total": "TOTAL"},
)
SECTIONED = Table(
    primary_key=("code", "month"),
    header_row=True,
    columns={
        "kind": Column(dtype=DType.STR, source_name="section"),
        "code": Column(dtype=DType.STR, source_name="Code"),
        "month": Column(dtype=DType.DATE, source_name="period", time_format="%B %Y"),
        "count": Column(dtype=DType.I64, source_name="Count"),
    }
    | SAID,
)
SECTIONS = b"""Trusts,April 2026,May 2026
Code,Count,Count
0A1,"1,200",12
TOTAL,"1,200",12
Others,April 2026,May 2026
Code,Count,Count
0C3,7,8
TOTAL,7,8
"""


def _sectioned(*, source: Source, data: bytes, tmp_path: Path) -> pl.DataFrame:
    raw = tmp_path / "file.csv"
    raw.write_bytes(data)
    return build_publications(
        table=SECTIONED,
        raw=RawKey(path=raw, source=source, key=REVISION, into=tmp_path),
    ).collect()


def test_a_file_in_sections_is_read_a_row_for_each_period_and_given_its_key(
    tmp_path: Path,
) -> None:
    built = _sectioned(source=IN_SECTIONS, data=SECTIONS, tmp_path=tmp_path)

    july, revised = date(2025, 7, 1), date(2026, 2, 12)
    assert built.rows() == [
        ("Trusts", "0A1", date(2026, 4, 1), 1200, july, revised),
        ("Trusts", "0A1", date(2026, 5, 1), 12, july, revised),
        ("Others", "0C3", date(2026, 4, 1), 7, july, revised),
        ("Others", "0C3", date(2026, 5, 1), 8, july, revised),
    ]


def test_a_file_in_sections_with_a_column_the_reader_adds_is_refused(
    tmp_path: Path,
) -> None:
    data = SECTIONS.replace(b"Code,Count,Count", b"key_revised_on,Count,Count")

    with pytest.raises(CleanError) as raised:
        _sectioned(source=IN_SECTIONS, data=data, tmp_path=tmp_path)

    assert "the file has a column key_revised_on, a name the reader adds" in str(
        raised.value
    )


def test_a_source_of_sections_that_says_no_total_is_refused(tmp_path: Path) -> None:
    untotalled = Source(
        fetch="http_publications",
        hosts=("www.example.org",),
        terms="Synthetic test data",
        params={"sections": "Trusts; Others"},
    )

    with pytest.raises(CleanError) as raised:
        _sectioned(source=untotalled, data=SECTIONS, tmp_path=tmp_path)

    assert "params.section_total is the labels the row that ends each section's" in (
        str(raised.value)
    )


# A source one of whose files writes a mark after a key, read less it, the
# mark kept in a flag beside it, in a file read by its header row, by
# position or in sections
MARKED = Source(
    fetch="http_publications",
    hosts=("www.example.org",),
    terms="Synthetic test data",
    params={"key_marks": "code: *"},
)
FLAG = {"marked": Column(dtype=DType.BOOL, source_name="key_marked")}
FLAGGED = Table(
    primary_key=("code",), header_row=True, columns={"code": TEXT} | FLAG | SAID
)


def _marked(
    *, source: Source, table: Table, data: bytes, tmp_path: Path
) -> list[tuple[object, ...]]:
    # Each row's key and its flag
    raw = tmp_path / "file.csv"
    raw.write_bytes(data)
    built = build_publications(
        table=table, raw=RawKey(path=raw, source=source, key=REVISION, into=tmp_path)
    )
    return built.select("code", "marked").collect().rows()


def test_a_key_is_read_less_its_mark_and_the_mark_kept_beside_it(
    tmp_path: Path,
) -> None:
    built = _marked(
        source=MARKED,
        table=FLAGGED,
        data=b"code\n 0A1* \n0C3\n",
        tmp_path=tmp_path,
    )

    assert built == [("0A1", True), ("0C3", False)]


def test_a_key_is_read_less_its_mark_in_a_file_without_a_header_row(
    tmp_path: Path,
) -> None:
    # The flag is no field of the file, so the file's fields are its other
    # columns, by position
    unheaded = Table(primary_key=("code",), columns=COUNTED | FLAG | SAID)

    built = _marked(
        source=MARKED, table=unheaded, data=b"0A1*,12\n0C3,7\n", tmp_path=tmp_path
    )

    assert built == [("0A1", True), ("0C3", False)]


def test_a_key_is_read_less_its_mark_in_a_file_in_sections(tmp_path: Path) -> None:
    source = Source(
        fetch="http_publications",
        hosts=("www.example.org",),
        terms="Synthetic test data",
        params={**IN_SECTIONS.params, **MARKED.params},
    )
    table = Table(
        primary_key=SECTIONED.primary_key,
        header_row=True,
        columns=SECTIONED.columns | FLAG,
    )
    data = SECTIONS.replace(b"0C3,7,8", b"0C3*,7,8")

    built = _marked(source=source, table=table, data=data, tmp_path=tmp_path)

    assert built == [
        ("0A1", False),
        ("0A1", False),
        ("0C3", True),
        ("0C3", True),
    ]


def test_a_file_with_a_column_of_the_flag_the_reader_adds_is_refused(
    tmp_path: Path,
) -> None:
    problem = _refusal(
        table=HEADED,
        data=b"code,count,key_marked\n0A1,12,true\n",
        key=REVISION,
        tmp_path=tmp_path,
    )

    assert "the file has a column key_marked, a name the reader adds" in problem

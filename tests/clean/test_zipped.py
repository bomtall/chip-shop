from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.clean import zipped
from fryer.clean.error import CleanError
from fryer.clean.raw_key import RawKey
from fryer.clean.zipped import build_zipped
from fryer.core.declaration import DUPLICATE, REPEAT, Column, DType, Source, Table
from tests.core.zips import (
    OTHER_STREET,
    OUTCOMES,
    ROWS,
    STREET,
    deflated,
    misnamed,
    misplaced,
    too_new,
)

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

# Each key's street members, as police crime names them
STREETS = Source(
    fetch="http_zip",
    url="https://data.example.org/archive/{key}.zip",
    hosts=("data.example.org",),
    terms="Synthetic test data",
    params={"member_prefix": "{key}/", "member_suffix": "-street.csv"},
)
KEY = "2024-05"
TEXT = Column(dtype=DType.STR)
PLACES = Table(
    primary_key=("id",), header_row=True, columns={"id": TEXT, "place": TEXT}
)
KEYED = Table(
    primary_key=("member", "row"),
    header_row=True,
    columns={
        "id": TEXT,
        "place": TEXT,
        "member": Column(dtype=DType.STR, source_name="zip_member"),
        "row": Column(dtype=DType.I64, source_name="zip_row"),
    },
)

# Whose members may give a key more than once
REPEATING = Table(
    primary_key=("id",),
    header_row=True,
    repeats_keys=True,
    columns={"id": TEXT, "place": TEXT},
)
COUNTED = Table(
    primary_key=("id",),
    header_row=True,
    columns={"id": TEXT, "count": Column(dtype=DType.I64)},
)


# The same, with no header row in a member, as Code-Point Open writes them
UNHEADED = PLACES.model_copy(update={"header_row": False})
UNHEADED_KEYED = KEYED.model_copy(update={"header_row": False})
UNHEADED_ROWS = b'"1","Example Street"\r\n"2",""\r\n'


def _built(*, table: Table, data: bytes, tmp_path: Path) -> pl.DataFrame:
    raw = tmp_path / "archive.zip"
    raw.write_bytes(data)
    into = tmp_path / "members"
    into.mkdir()
    return build_zipped(
        table=table, raw=RawKey(path=raw, source=STREETS, key=KEY, into=into)
    ).collect()


def _refusal(*, table: Table, data: bytes, tmp_path: Path) -> str:
    with pytest.raises(CleanError) as raised:
        _built(table=table, data=data, tmp_path=tmp_path)
    return str(raised.value)


def test_the_members_named_are_read_together(tmp_path: Path) -> None:
    data = deflated(
        members={STREET: ROWS, OTHER_STREET: b"id,place\r\n3,Fixture Lane\r\n"}
        | {OUTCOMES: b"other,columns\r\n1,2\r\n"}
    )

    built = _built(table=PLACES, data=data, tmp_path=tmp_path)

    assert built.to_dict(as_series=False) == {
        "id": ["1", "2", "3"],
        "place": ["Example Street", "Sample Road", "Fixture Lane"],
    }


def test_a_row_is_keyed_by_its_member_and_its_place_in_it(tmp_path: Path) -> None:
    data = deflated(members={STREET: ROWS, OTHER_STREET: ROWS})

    built = _built(table=KEYED, data=data, tmp_path=tmp_path)

    assert built.select("member", "row").rows() == [
        (STREET, 1),
        (STREET, 2),
        (OTHER_STREET, 1),
        (OTHER_STREET, 2),
    ]


def test_members_are_copied_out_by_their_place_never_their_name(
    tmp_path: Path,
) -> None:
    raw = tmp_path / "archive.zip"
    raw.write_bytes(deflated(members={STREET: ROWS, OTHER_STREET: ROWS}))
    into = tmp_path / "members"
    into.mkdir()

    build_zipped(
        table=PLACES, raw=RawKey(path=raw, source=STREETS, key=KEY, into=into)
    ).collect()

    # Each copy, read as text, and cleaned
    assert sorted(path.name for path in into.iterdir()) == [
        "0-0.parquet",
        "0.csv",
        "0.parquet",
        "1-0.parquet",
        "1.csv",
        "1.parquet",
    ]


def test_a_member_is_cleaned_a_slice_at_a_time_as_one(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(zipped, "CLEANED_AT_ONCE", 1)
    data = deflated(members={STREET: ROWS, OTHER_STREET: ROWS})

    built = _built(table=KEYED, data=data, tmp_path=tmp_path)

    assert built.select("member", "row", "place").rows() == [
        (STREET, 1, "Example Street"),
        (STREET, 2, "Sample Road"),
        (OTHER_STREET, 1, "Example Street"),
        (OTHER_STREET, 2, "Sample Road"),
    ]
    assert sorted(path.name for path in (tmp_path / "members").glob("*-*.parquet")) == [
        "0-0.parquet",
        "0-1.parquet",
        "1-0.parquet",
        "1-1.parquet",
    ]


def test_a_key_is_numbered_across_members_and_slices_in_the_order_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # Each key's rows are numbered once every slice of every member is read
    monkeypatch.setattr(zipped, "CLEANED_AT_ONCE", 1)
    again = b"id,place\r\n1,Example Street\r\n1,Fixture Lane\r\n"
    data = deflated(members={STREET: ROWS, OTHER_STREET: again})

    built = _built(table=REPEATING, data=data, tmp_path=tmp_path)

    assert built.select("id", REPEAT, DUPLICATE).rows() == [
        ("1", 1, False),
        ("2", 1, False),
        ("1", 2, True),
        ("1", 3, False),
    ]


def test_a_value_that_does_not_clean_in_a_later_slice_fails_the_build(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(zipped, "CLEANED_AT_ONCE", 1)
    data = deflated(members={STREET: b"id,count\r\n1,2\r\n2,many\r\n"})

    with pytest.raises(pl.exceptions.InvalidOperationError) as raised:
        _built(table=COUNTED, data=data, tmp_path=tmp_path)

    assert "many" in str(raised.value)


def test_a_member_with_no_rows_gives_its_columns(tmp_path: Path) -> None:
    data = deflated(members={STREET: b"id,place\r\n"})

    built = _built(table=PLACES, data=data, tmp_path=tmp_path)

    assert built.height == 0
    assert built.schema == pl.Schema({"id": pl.String, "place": pl.String})


def test_an_empty_field_is_null_whether_quoted_or_not(tmp_path: Path) -> None:
    data = deflated(members={STREET: b'id,place\r\n1,\r\n2,""\r\n'})

    built = _built(table=PLACES, data=data, tmp_path=tmp_path)

    assert built["place"].to_list() == [None, None]


def test_a_zip_that_does_not_read_fails_the_build(tmp_path: Path) -> None:
    data = deflated(members={STREET: ROWS})

    refusal = _refusal(table=PLACES, data=data[: len(data) // 2], tmp_path=tmp_path)

    assert "the zip does not read: File is not a zip file" in refusal


@pytest.mark.parametrize(
    ("damage", "found"),
    [
        pytest.param(too_new, "zip file version 8.2", id="too new"),
        pytest.param(misplaced, "starts before the zip does", id="misplaced"),
        pytest.param(misnamed, "invalid start byte", id="misnamed"),
    ],
)
def test_a_zip_damaged_another_way_fails_the_build(
    damage: Callable[..., bytes], found: str, tmp_path: Path
) -> None:
    data = damage(data=deflated(members={STREET: ROWS}))

    refusal = _refusal(table=PLACES, data=data, tmp_path=tmp_path)

    assert "the zip does not read: " in refusal
    assert found in refusal


def test_a_zip_without_its_members_fails_the_build(tmp_path: Path) -> None:
    refusal = _refusal(
        table=PLACES, data=deflated(members={OUTCOMES: ROWS}), tmp_path=tmp_path
    )

    assert "the zip does not read: the zip holds no member named" in refusal


def test_a_member_with_a_column_the_reader_adds_fails_the_build(
    tmp_path: Path,
) -> None:
    data = deflated(members={STREET: b"id,place,zip_row\r\n1,Example Street,7\r\n"})

    refusal = _refusal(table=KEYED, data=data, tmp_path=tmp_path)

    assert f"{STREET} has a column zip_row, a name the reader adds" in refusal


def test_a_member_whose_columns_differ_is_named_in_the_error(tmp_path: Path) -> None:
    data = deflated(
        members={STREET: ROWS, OTHER_STREET: b"id,place,extra\r\n3,Fixture Lane,x\r\n"}
    )

    refusal = _refusal(table=PLACES, data=data, tmp_path=tmp_path)

    assert f"{OTHER_STREET}: the source has columns that are not declared: extra" in (
        refusal
    )


def test_a_member_with_no_header_row_is_read_by_position(tmp_path: Path) -> None:
    data = deflated(members={STREET: UNHEADED_ROWS, OTHER_STREET: b'"3","x"\r\n'})

    built = _built(table=UNHEADED, data=data, tmp_path=tmp_path)

    assert built.to_dict(as_series=False) == {
        "id": ["1", "2", "3"],
        "place": ["Example Street", None, "x"],
    }


def test_a_member_with_no_header_row_is_keyed_from_its_first_row(
    tmp_path: Path,
) -> None:
    data = deflated(members={STREET: UNHEADED_ROWS})

    built = _built(table=UNHEADED_KEYED, data=data, tmp_path=tmp_path)

    assert built.select("member", "row").rows() == [(STREET, 1), (STREET, 2)]


def test_a_member_with_no_header_row_and_a_field_not_quoted_fails(
    tmp_path: Path,
) -> None:
    data = deflated(members={STREET: b'"1",\r\n'})

    with pytest.raises(pl.exceptions.InvalidOperationError) as raised:
        _built(table=UNHEADED, data=data, tmp_path=tmp_path)

    assert "a row has fewer than the 2 fields declared" in str(raised.value)

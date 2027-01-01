from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.clean.error import CleanError
from fryer.clean.key_marks import read_key_marks
from fryer.core.declaration import Column, DType, Table
from fryer.core.key_marks import KeyMarks

if TYPE_CHECKING:
    from collections.abc import Sequence

# A table of providers by code, the code read from either of two headers,
# and the flag of its mark
TABLE = Table(
    primary_key=("code",),
    header_row=True,
    columns={
        "code": Column(dtype=DType.STR, source_name="Code", also_named=("Org Code",)),
        "marked": Column(dtype=DType.BOOL, source_name="key_marked"),
        "count": Column(dtype=DType.I64, source_name="Count"),
    },
)
STAR = KeyMarks(column="code", mark="*")


def _read(
    *, codes: Sequence[str | None], header: str, marks: KeyMarks
) -> list[tuple[str | None, str]]:
    raw = pl.LazyFrame(
        {header: list(codes), "Count": ["1"] * len(codes)},
        schema=dict.fromkeys((header, "Count"), pl.String),
    )
    read = read_key_marks(table=TABLE, raw=raw, marks=marks).collect()
    return read.select(header, "key_marked").rows()


def test_a_key_that_ends_with_the_mark_is_read_less_it_and_flagged() -> None:
    # Padded or not, the mark after a space or not; a key without it, or
    # null, is read as written and not flagged
    read = _read(
        codes=[" 0A1* ", "0B2", "0C3 *", None, " 0D4 "], header="Code", marks=STAR
    )

    assert read == [
        (" 0A1", "true"),
        ("0B2", "false"),
        ("0C3 ", "true"),
        (None, "false"),
        (" 0D4 ", "false"),
    ]


def test_a_file_that_writes_no_mark_has_every_key_unflagged() -> None:
    read = _read(codes=["0A1", "0B2"], header="Code", marks=STAR)

    assert read == [("0A1", "false"), ("0B2", "false")]


def test_a_key_is_read_by_whichever_of_its_names_the_file_gives() -> None:
    read = _read(codes=["0A1*"], header="Org Code", marks=STAR)

    assert read == [("0A1", "true")]


def test_a_mark_of_more_than_one_character_is_read_off_whole() -> None:
    noted = KeyMarks(column="code", mark="[note 1]")

    read = _read(codes=["0A1 [note 1]", "0B2 [note"], header="Code", marks=noted)

    assert read == [
        ("0A1 ", "true"),
        ("0B2 [note", "false"),
    ]


@pytest.mark.parametrize(
    "written",
    ["*0A1", "0A*1", "0A1**", "0A1* *", "*", " * "],
    ids=["before", "within", "twice", "twice apart", "alone", "alone padded"],
)
def test_a_key_that_gives_the_mark_otherwise_fails_the_build(written: str) -> None:
    with pytest.raises(CleanError) as raised:
        _read(codes=["0B2", written], header="Code", marks=STAR)

    assert (
        f"column Code has {written}, which gives the mark params.key_marks names,"
        " *, otherwise than once after the key's text, so it is not read as a key"
    ) in str(raised.value)

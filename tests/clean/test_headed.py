from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.clean.headed import scan_headed_csv

if TYPE_CHECKING:
    from pathlib import Path

HEADER = "id,price,area\r\n"
# Read alike whether the source quotes the fields it leaves empty or not
EITHER = pytest.mark.parametrize(
    "quotes_empty_fields", [True, False], ids=["quoted", "not quoted"]
)


def _write(*, directory: Path, name: str, text: str) -> Path:
    path = directory / name
    path.write_text(text, encoding="utf-8", newline="")
    return path


@EITHER
def test_fields_are_read_by_the_header_as_text(
    tmp_path: Path, *, quotes_empty_fields: bool
) -> None:
    path = _write(directory=tmp_path, name="s.csv", text=HEADER + "s1,250000,81.5\r\n")

    frame = scan_headed_csv(path=path, quotes_empty_fields=quotes_empty_fields)

    assert frame.collect().schema == pl.Schema(
        {"id": pl.String, "price": pl.String, "area": pl.String}
    )
    assert frame.collect().rows() == [("s1", "250000", "81.5")]


def test_columns_keep_the_order_and_names_of_the_header(tmp_path: Path) -> None:
    text = "area,id,Price\r\n81.5,s1,250000\r\n"
    path = _write(directory=tmp_path, name="s.csv", text=text)

    frame = scan_headed_csv(path=path, quotes_empty_fields=True).collect()

    assert frame.columns == ["area", "id", "Price"]


def test_a_byte_order_mark_is_not_part_of_the_first_name(tmp_path: Path) -> None:
    path = _write(directory=tmp_path, name="s.csv", text="\ufeff" + HEADER + "s1,1,2\n")

    frame = scan_headed_csv(path=path, quotes_empty_fields=True).collect()

    assert frame.columns == ["id", "price", "area"]


def test_a_field_quoted_where_it_holds_a_comma_is_one_field(tmp_path: Path) -> None:
    text = HEADER + '"s1, upper",1,2\r\n'
    path = _write(directory=tmp_path, name="s.csv", text=text)

    frame = scan_headed_csv(path=path, quotes_empty_fields=True).collect()

    assert frame["id"].to_list() == ["s1, upper"]


@EITHER
def test_a_quoted_empty_field_is_null(
    tmp_path: Path, *, quotes_empty_fields: bool
) -> None:
    path = _write(directory=tmp_path, name="s.csv", text=HEADER + 's1,"",""\r\n')

    frame = scan_headed_csv(path=path, quotes_empty_fields=quotes_empty_fields)

    assert frame.collect().rows() == [("s1", None, None)]


def test_an_empty_field_not_quoted_is_null_from_a_source_that_does_not_quote_it(
    tmp_path: Path,
) -> None:
    path = _write(directory=tmp_path, name="s.csv", text=HEADER + "s1,,\r\n")

    frame = scan_headed_csv(path=path, quotes_empty_fields=False).collect()

    assert frame.rows() == [("s1", None, None)]


def test_a_short_row_is_padded_from_a_source_that_does_not_quote_empty_fields(
    tmp_path: Path,
) -> None:
    # For the raw validators to catch, as a file cut off mid-row
    path = _write(directory=tmp_path, name="s.csv", text=HEADER + "s1,1\r\ns2\r\n")

    frame = scan_headed_csv(path=path, quotes_empty_fields=False).collect()

    assert frame.rows() == [("s1", "1", None), ("s2", None, None)]


@pytest.mark.parametrize(
    "rows",
    [
        "s1,1,2\r\ns2,1\r\n",
        "s1,1,2\r\ns2\r\n",
        "s1,1,2\r\ns2,1,\r\n",
        "s1,1,2\r\n,1,2\r\n",
        "s1,1\r\ns2,1,2\r\n",
    ],
)
def test_a_row_short_of_fields_or_with_an_empty_one_not_quoted_is_refused(
    tmp_path: Path, rows: str
) -> None:
    path = _write(directory=tmp_path, name="s.csv", text=HEADER + rows)

    with pytest.raises(pl.exceptions.InvalidOperationError) as raised:
        scan_headed_csv(path=path, quotes_empty_fields=True).collect()

    assert "a row has fewer than the 3 fields its header names" in str(raised.value)


@EITHER
def test_a_row_with_more_fields_than_the_header_is_refused(
    tmp_path: Path, *, quotes_empty_fields: bool
) -> None:
    text = HEADER + "s1,1,2\r\ns2,1,2,extra\r\n"
    path = _write(directory=tmp_path, name="s.csv", text=text)
    frame = scan_headed_csv(path=path, quotes_empty_fields=quotes_empty_fields)

    with pytest.raises(pl.exceptions.ComputeError) as raised:
        frame.collect()

    assert "more fields" in str(raised.value)


@EITHER
def test_a_path_is_read_as_one_file_not_a_pattern(
    tmp_path: Path, *, quotes_empty_fields: bool
) -> None:
    path = _write(directory=tmp_path, name="s[1].csv", text=HEADER + "s1,1,2\n")
    _write(directory=tmp_path, name="s1.csv", text=HEADER + "other,1,2\n")

    frame = scan_headed_csv(path=path, quotes_empty_fields=quotes_empty_fields)

    assert frame.collect()["id"].to_list() == ["s1"]

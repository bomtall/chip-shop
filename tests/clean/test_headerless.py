from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.clean.headerless import scan_headerless_csv
from fryer.core.declaration import Table

if TYPE_CHECKING:
    from pathlib import Path

# Declared out of alphabetical order, so the test sees fields taken by position
TABLE = Table.model_validate(
    {
        "primary_key": ["id"],
        "columns": {
            "id": {"dtype": "str"},
            "price": {"dtype": "i64", "source_name": "Price"},
            "area": {"dtype": "f64", "digits": 6},
        },
    }
)


def _write(*, directory: Path, name: str, text: str) -> Path:
    path = directory / name
    path.write_text(text, encoding="utf-8")
    return path


def test_fields_are_the_declared_columns_by_position_as_text(tmp_path: Path) -> None:
    path = _write(directory=tmp_path, name="sales.csv", text='"s1","250000","81.5"\n')

    frame = scan_headerless_csv(path=path, table=TABLE).collect()

    assert frame.schema == pl.Schema(
        {"id": pl.String, "Price": pl.String, "area": pl.String}
    )
    assert frame.rows() == [("s1", "250000", "81.5")]


def test_a_quoted_empty_field_is_null(tmp_path: Path) -> None:
    path = _write(directory=tmp_path, name="sales.csv", text='"s1","",""\r\n')

    frame = scan_headerless_csv(path=path, table=TABLE).collect()

    assert frame.rows() == [("s1", None, None)]


@pytest.mark.parametrize(
    "rows",
    [
        '"s1","1","2"\n"s2","1"\n',
        '"s1","1","2"\n"s2"\n',
        '"s1","1","2"\n"s2","1",\n',
        '"s1","1","2"\n,"1","2"\n',
        '"s1","1"\n"s2","1","2"\n',
    ],
)
def test_a_row_short_of_fields_or_with_one_not_quoted_is_refused(
    tmp_path: Path, rows: str
) -> None:
    path = _write(directory=tmp_path, name="sales.csv", text=rows)

    with pytest.raises(pl.exceptions.InvalidOperationError) as raised:
        scan_headerless_csv(path=path, table=TABLE).collect()

    assert "a row has fewer than the 3 fields declared" in str(raised.value)


def test_a_row_with_more_fields_than_declared_is_refused(tmp_path: Path) -> None:
    text = '"s1","1","2"\n"s2","1","2","extra"\n'
    path = _write(directory=tmp_path, name="sales.csv", text=text)

    with pytest.raises(pl.exceptions.ComputeError) as raised:
        scan_headerless_csv(path=path, table=TABLE).collect()

    assert "more fields" in str(raised.value)


def test_a_path_is_read_as_one_file_not_a_pattern(tmp_path: Path) -> None:
    path = _write(directory=tmp_path, name="sales[1].csv", text='"s1","1","2"\n')
    _write(directory=tmp_path, name="sales1.csv", text='"other","1","2"\n')

    frame = scan_headerless_csv(path=path, table=TABLE).collect()

    assert frame["id"].to_list() == ["s1"]

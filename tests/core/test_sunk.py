from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.core.sunk import sunk

if TYPE_CHECKING:
    from pathlib import Path


def test_the_frame_is_written(tmp_path: Path) -> None:
    path = tmp_path / "rows.parquet"

    sunk(frame=pl.LazyFrame({"a": [1, 2]}), path=path)

    assert pl.read_parquet(path).to_dicts() == [{"a": 1}, {"a": 2}]


def test_a_failed_sink_has_its_file_in_place_as_it_returns(tmp_path: Path) -> None:
    # So a removal of the folder straight after finds every file there is
    path = tmp_path / "rows.parquet"
    failing = pl.LazyFrame({"a": ["1", "1.5"]}).select(pl.col("a").cast(pl.Int64))

    with pytest.raises(pl.exceptions.InvalidOperationError):
        sunk(frame=failing, path=path)

    assert [each.name for each in tmp_path.iterdir()] == ["rows.parquet"]

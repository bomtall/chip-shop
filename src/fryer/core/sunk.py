from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path

    import polars as pl


def sunk(*, frame: pl.LazyFrame, path: Path) -> None:
    # Into a file opened here, never polars' own opening of the path: a sink
    # that fails can return before polars has created the file, which then
    # appears in a work folder as it is removed, so the removal fails and
    # hides the error. An opened file is in the folder already, and what
    # polars writes late goes into it, removed or not
    with path.open("wb") as file:
        frame.sink_parquet(file)

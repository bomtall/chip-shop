from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable

    import polars as pl

# A derived asset's build, which takes each input it reads by keyword
type Build = Callable[..., pl.LazyFrame]

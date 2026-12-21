from typing import TYPE_CHECKING

import polars as pl

if TYPE_CHECKING:
    from collections.abc import Mapping


def map_codes(*, column: str, codes: Mapping[str, str]) -> pl.Expr:
    # Strict, so a code the declaration does not list fails the build instead of
    # becoming a null; a null stays null
    return pl.col(column).replace_strict(codes, return_dtype=pl.String)

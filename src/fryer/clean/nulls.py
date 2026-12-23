import polars as pl


def null_text(*, column: str, nulls: tuple[str, ...]) -> pl.Expr:
    # The text a source writes for a value it does not have, such as -1, made a
    # null before the column is cast or mapped, so no number or label holds it
    text = pl.col(column)
    return pl.when(~text.is_in(nulls)).then(text).alias(column)

import polars as pl


def refuse_rows(*, where: pl.Expr, reason: pl.Expr, value: pl.Expr) -> pl.Expr:
    # Polars has no expression that raises, so the reason for each refused row
    # is cast to a number, which no text holding the reason reads as. The cast
    # fails the build, and its error quotes the reason
    reasons = pl.when(where).then(reason).cast(pl.Int64, strict=True)
    return pl.when(reasons.is_null()).then(value)

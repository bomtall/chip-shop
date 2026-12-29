import polars as pl

# A period as a source writes it, as the first day of that period, as the
# aggregates keep a month or a quarter


def first_of_month(*, period: pl.Expr) -> pl.Expr:
    # A month written 2024-05, as the ONS, the BIS and Eurostat write one
    return (period + "-01").str.to_date("%Y-%m-%d")


def first_of_quarter(*, period: pl.Expr) -> pl.Expr:
    # A quarter written 2024-Q2, as the BIS writes one
    year, quarter = (
        period.str.split_exact("-Q", 1).struct.field(field)
        for field in ("field_0", "field_1")
    )
    return pl.date(year.cast(pl.Int32), (quarter.cast(pl.Int8) - 1) * 3 + 1, 1)

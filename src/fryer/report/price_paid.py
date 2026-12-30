import polars as pl

from fryer.report import price_paid_by_year
from fryer.report.notebook import notebook_table


def by_year(*, price_paid: pl.LazyFrame) -> pl.LazyFrame:
    # The notebook's table of each year's sales, of the year the key reads,
    # in the types the declaration gives it
    return notebook_table(
        app=price_paid_by_year.app, inputs={"sales": price_paid}, output="by_year"
    ).cast({"year": pl.Int64, "sales": pl.Int64})

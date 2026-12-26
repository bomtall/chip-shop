import polars as pl

# The census areas of 2021, the newest the postcode directory places every
# postcode of England and Wales in
AREA = "lsoa_2021_code"


def by_lsoa(
    *, price_paid: pl.LazyFrame, postcode_directory: pl.LazyFrame
) -> pl.LazyFrame:
    # Each sale placed by its postcode in its area, by the directory the key
    # reads, then counted and totalled per area and month. A sale whose
    # postcode is missing, not in the directory, or in no area is left out,
    # which the declaration bounds by the share of sales it may lose
    areas = postcode_directory.select("postcode", AREA).drop_nulls()
    return (
        price_paid.join(areas, on="postcode", how="inner")
        .group_by(AREA, month=pl.col("date").dt.truncate("1mo"))
        .agg(
            sales=pl.len().cast(pl.Int64),
            total_price=pl.col("price").sum(),
            median_price=pl.col("price").median(),
        )
        .select(AREA, "month", "sales", "total_price", "median_price")
    )

import polars as pl

# England's nine regions by their GSS codes, and Wales by its country's, as
# it has no regions: the areas the ONS gives median prices for
REGION = "region_code"
# The directory gives a postcode outside England's regions a pseudo region,
# W99999999 in Wales, which names no area, so its country's code stands in
PSEUDO_SUFFIX = "99999999"
# The width of a price band, in pounds
BAND = 1_000


def by_region(
    *, price_paid: pl.LazyFrame, postcode_directory: pl.LazyFrame
) -> pl.LazyFrame:
    # Counted and totalled, not given medians, since the median of a group
    # does not combine with its neighbours' into a region's or a year's, which
    # the price bands give instead
    return (
        _placed(price_paid=price_paid, postcode_directory=postcode_directory)
        .group_by(
            REGION,
            "property_type",
            "old_new",
            "tenure_duration",
            "transaction_type",
            month=pl.col("date").dt.truncate("1mo"),
        )
        .agg(sales=pl.len().cast(pl.Int64), total_price=pl.col("price").sum())
        .select(
            REGION,
            "month",
            "property_type",
            "old_new",
            "tenure_duration",
            "transaction_type",
            "sales",
            "total_price",
        )
    )


def by_band(
    *, price_paid: pl.LazyFrame, postcode_directory: pl.LazyFrame
) -> pl.LazyFrame:
    # A band holds the prices above the band below it up to and including its
    # top, as stamp duty's thresholds do, so the many sales at a threshold
    # exactly are counted below it, where they are taxed
    return (
        _placed(price_paid=price_paid, postcode_directory=postcode_directory)
        .group_by(
            REGION,
            "transaction_type",
            # A key's year, which a reader of several keys has no other way to
            # tell apart
            year=pl.col("date").dt.year().cast(pl.Int64),
            band_top=(pl.col("price") + BAND - 1) // BAND * BAND,
        )
        .agg(sales=pl.len().cast(pl.Int64))
        .select("year", REGION, "transaction_type", "band_top", "sales")
    )


def _placed(
    *, price_paid: pl.LazyFrame, postcode_directory: pl.LazyFrame
) -> pl.LazyFrame:
    # Each sale placed by its postcode in its region, by the directory the key
    # reads. A sale whose postcode is missing, not in the directory, or with no
    # grid reference, and so in no region, is left out, which the declaration
    # bounds by the share of sales it may lose
    region = pl.col("region_code")
    regions = postcode_directory.select(
        "postcode",
        pl.when(region.str.ends_with(PSEUDO_SUFFIX))
        .then(pl.col("country_code"))
        .otherwise(region)
        .alias(REGION),
    ).drop_nulls()
    return price_paid.join(regions, on="postcode", how="inner")

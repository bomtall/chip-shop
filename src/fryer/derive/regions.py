import polars as pl

# England's nine regions by their GSS codes, and Wales by its country's, as
# it has no regions: the areas the ONS gives its regional figures for
REGION = "region_code"
# The directory gives a postcode outside England's regions a pseudo region,
# W99999999 in Wales, which names no area, so its country's code stands in
PSEUDO_SUFFIX = "99999999"


def region_of() -> pl.Expr:
    # A postcode's region by the directory's columns, null where it has no
    # grid reference, so no region
    region = pl.col("region_code")
    return (
        pl.when(region.str.ends_with(PSEUDO_SUFFIX))
        .then(pl.col("country_code"))
        .otherwise(region)
        .alias(REGION)
    )

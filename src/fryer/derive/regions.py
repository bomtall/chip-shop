import polars as pl

# England's nine regions by their GSS codes, and Wales and Scotland by their
# countries', as they have no regions: the areas the ONS and DfT give their
# figures for
REGION = "region_code"
# The directory gives a postcode outside England's regions a pseudo region,
# W99999999 in Wales, which names no area, so its country's code stands in
PSEUDO_SUFFIX = "99999999"


def region_of() -> pl.Expr:
    # The region of a row of the postcode directory, null for a postcode
    # with no grid reference, which is in no region
    region = pl.col(REGION)
    return (
        pl.when(region.str.ends_with(PSEUDO_SUFFIX))
        .then(pl.col("country_code"))
        .otherwise(region)
        .alias(REGION)
    )

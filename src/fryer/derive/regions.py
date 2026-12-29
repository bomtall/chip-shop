from typing import TYPE_CHECKING

import polars as pl

if TYPE_CHECKING:
    from collections.abc import Sequence

# England's nine regions by their GSS codes, and Wales and Scotland by their
# countries', as they have no regions: the areas regional figures are
# published for
REGION = "region_code"
# The directory's columns placing a postcode in an LSOA, of the census of
# 2021 and of 2011; an LSOA the two share is the same area
CENSUS_LSOAS = ("lsoa_2021_code", "lsoa_2011_code")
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


def majority_regions(
    *, postcode_directory: pl.LazyFrame, columns: Sequence[str], code: str
) -> pl.LazyFrame:
    """Place each area the directory's columns code in one region.

    The region holding most of the area's postcodes, the lowest region code
    of a tie, as an area on a region's edge can hold postcodes the directory
    places in the next. One row a code, named code, so a join on it places a
    row once; a code of several columns, as an LSOA of 2011 and of 2021 that
    are the same area, counts the postcodes of each.
    """
    placed = postcode_directory.select(*columns, region_of())
    codes = pl.concat(
        [placed.select(pl.col(column).alias(code), REGION) for column in columns]
    ).drop_nulls()
    return (
        codes.group_by(code, REGION)
        .agg(postcodes=pl.len())
        .group_by(code)
        .agg(
            pl.col(REGION)
            .sort_by("postcodes", REGION, descending=[True, False])
            .first()
        )
    )

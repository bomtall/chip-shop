import polars as pl

from fryer.derive.regions import REGION, region_of

# police.uk places a crime in the LSOA its map point is in, of the census of
# 2011 in its older months and of 2021 in its newer, so an area is looked up
# by the code of either; an LSOA the two share is the same area
LSOA = "lsoa_code"
CENSUS_AREAS = ("lsoa_2021_code", "lsoa_2011_code")
OUTCOME = "last_outcome_category"


def by_region(
    *, street_crime: pl.LazyFrame, postcode_directory: pl.LazyFrame
) -> pl.LazyFrame:
    # The force is kept beside the region, so a page can compare forces and
    # say which supplied each month
    return (
        _placed(street_crime=street_crime, postcode_directory=postcode_directory)
        .group_by("month", REGION, "reported_by", "crime_type")
        .agg(crimes=pl.len().cast(pl.Int64))
        .select("month", REGION, "reported_by", "crime_type", "crimes")
    )


def by_lsoa(
    *, street_crime: pl.LazyFrame, postcode_directory: pl.LazyFrame
) -> pl.LazyFrame:
    # A year's crimes in each area, so a page can say how few areas hold most
    # of them
    return (
        _placed(street_crime=street_crime, postcode_directory=postcode_directory)
        .group_by(LSOA, REGION, "crime_type", year=_year())
        .agg(crimes=pl.len().cast(pl.Int64))
        .select("year", LSOA, REGION, "crime_type", "crimes")
    )


def by_outcome(
    *, street_crime: pl.LazyFrame, postcode_directory: pl.LazyFrame
) -> pl.LazyFrame:
    # Only crimes with an outcome: anti-social behaviour has none, nor do the
    # forces that publish none
    return (
        _placed(
            street_crime=street_crime.drop_nulls(OUTCOME),
            postcode_directory=postcode_directory,
        )
        .group_by(REGION, "crime_type", OUTCOME, year=_year())
        .agg(crimes=pl.len().cast(pl.Int64))
        .select("year", REGION, "crime_type", OUTCOME, "crimes")
    )


def _year() -> pl.Expr:
    # A key's year, which a reader of several keys has no other way to tell
    # apart
    return pl.col("month").dt.year().cast(pl.Int64)


def _placed(
    *, street_crime: pl.LazyFrame, postcode_directory: pl.LazyFrame
) -> pl.LazyFrame:
    # Each crime placed by its LSOA in its region, by the directory the key
    # reads. A crime with no LSOA, as every one in Northern Ireland and those
    # with no location are, or one the directory does not place, is left out,
    # which the declaration bounds by the share of crimes it may lose
    return street_crime.join(
        _regions(postcode_directory=postcode_directory), on=LSOA, how="inner"
    )


def _regions(*, postcode_directory: pl.LazyFrame) -> pl.LazyFrame:
    # Each LSOA in the region holding most of its postcodes, the lowest code
    # of a tie, as a few on a region's edge hold postcodes the directory
    # places in the next region; one LSOA a region, so a crime is placed once
    placed = postcode_directory.select(*CENSUS_AREAS, region_of())
    codes = pl.concat(
        [placed.select(pl.col(area).alias(LSOA), REGION) for area in CENSUS_AREAS]
    ).drop_nulls()
    return (
        codes.group_by(LSOA, REGION)
        .agg(postcodes=pl.len())
        .group_by(LSOA)
        .agg(
            pl.col(REGION)
            .sort_by("postcodes", REGION, descending=[True, False])
            .first()
        )
    )

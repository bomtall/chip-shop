import polars as pl

from fryer.derive.regions import CENSUS_LSOAS, REGION, majority_regions

# A circumstance the police did not record, which a key column cannot leave
# null, so every collision is counted
UNKNOWN = "unknown"
# The severity of a collision in which someone died within 30 days
FATAL = "fatal"
# The directory's code of a collision's district, which places it first; its
# LSOA, which DfT gives by the census of the year, is looked up by both
# censuses' codes, CENSUS_LSOAS
DISTRICT_CODES = ("local_authority_district_code",)


def by_circumstance(*, road_collisions: pl.LazyFrame) -> pl.LazyFrame:
    # Every collision of the year, read alone, so none is lost to a lookup
    return (
        road_collisions.group_by(
            "collision_severity",
            "day_of_week",
            # A key's year, which a reader of several keys has no other way to
            # tell apart
            year=pl.col("date").dt.year().cast(pl.Int64),
            # The hour it began, strictly read, so a time the source writes
            # another way fails the build
            hour=pl.col("time").str.to_time("%H:%M").dt.hour().cast(pl.Int64),
            light_conditions=pl.col("light_conditions").fill_null(UNKNOWN),
            # Text, as a limit not recorded has no number
            speed_limit=pl.col("speed_limit").cast(pl.String).fill_null(UNKNOWN),
            urban_or_rural_area=pl.col("urban_or_rural_area").fill_null(UNKNOWN),
        )
        .agg(_counted())
        .select(
            "year",
            "collision_severity",
            "hour",
            "day_of_week",
            "light_conditions",
            "speed_limit",
            "urban_or_rural_area",
            "collisions",
            "fatal_or_serious_adjusted",
        )
    )


def by_region(
    *, road_collisions: pl.LazyFrame, postcode_directory: pl.LazyFrame
) -> pl.LazyFrame:
    return (
        _placed(road_collisions=road_collisions, postcode_directory=postcode_directory)
        .group_by(
            REGION,
            "collision_severity",
            month=pl.col("date").dt.truncate("1mo"),
        )
        .agg(
            *_counted(),
            casualties=pl.col("number_of_casualties").sum(),
        )
        .select(
            REGION,
            "month",
            "collision_severity",
            "collisions",
            "fatal_or_serious_adjusted",
            "casualties",
        )
    )


def _counted() -> tuple[pl.Expr, ...]:
    # DfT's adjusted severity: a fatal collision is fatal however a force
    # records injuries, and any other counts by DfT's estimate of the chance
    # that it would have been serious had its force recorded injuries, as an
    # injury-based system such as CRASH does, so years and forces compare
    fatal = pl.col("collision_severity") == FATAL
    adjusted = (
        pl.when(fatal)
        .then(1.0)
        .otherwise(pl.col("collision_adjusted_severity_serious"))
    )
    return (
        pl.len().cast(pl.Int64).alias("collisions"),
        adjusted.sum().alias("fatal_or_serious_adjusted"),
    )


def _placed(
    *, road_collisions: pl.LazyFrame, postcode_directory: pl.LazyFrame
) -> pl.LazyFrame:
    # By the district the year's data codes the collision in, and where the
    # newest directory no longer names it, as for a district merged since, by
    # its LSOA, which Scotland's collisions have none of; each in the region
    # holding most of its postcodes, so one on a region's edge is placed
    # once. A collision placed by neither is left out, which the declaration
    # bounds by the share of collisions it may lose
    district, lsoa = "local_authority_ons_district", "lsoa_of_accident_location"
    by_district, by_lsoa = (
        majority_regions(
            postcode_directory=postcode_directory, columns=columns, code=code
        ).rename({REGION: placed})
        for columns, code, placed in (
            (DISTRICT_CODES, district, "by_district"),
            (CENSUS_LSOAS, lsoa, "by_lsoa"),
        )
    )
    return (
        road_collisions.join(by_district, on=district, how="left")
        .join(by_lsoa, on=lsoa, how="left")
        .with_columns(pl.coalesce("by_district", "by_lsoa").alias(REGION))
        .drop_nulls(REGION)
    )

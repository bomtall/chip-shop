import polars as pl

from fryer.derive.regions import REGION, region_of

# A circumstance the police did not record, which a key column cannot leave
# null, so every collision is counted
UNKNOWN = "unknown"
# The directory's codes of the areas a collision is placed in a region by:
# its district's, and its LSOA's of either census, which DfT gives by the
# census of the year
AREA_CODES = ("local_authority_district_code", "lsoa_2011_code", "lsoa_2021_code")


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
    fatal = pl.col("collision_severity") == "fatal"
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
    # its LSOA, which Scotland's collisions have none of. A collision placed by
    # neither is left out, which the declaration bounds by the share of
    # collisions it may lose
    areas = _areas(postcode_directory=postcode_directory)
    by_district = areas.rename(
        {"code": "local_authority_ons_district", REGION: "by_district"}
    )
    by_lsoa = areas.rename({"code": "lsoa_of_accident_location", REGION: "by_lsoa"})
    return (
        road_collisions.join(by_district, on="local_authority_ons_district", how="left")
        .join(by_lsoa, on="lsoa_of_accident_location", how="left")
        .with_columns(pl.coalesce("by_district", "by_lsoa").alias(REGION))
        .drop_nulls(REGION)
    )


def _areas(*, postcode_directory: pl.LazyFrame) -> pl.LazyFrame:
    # The region of every district and LSOA the directory places a postcode
    # in. A code whose postcodes are in two regions is left out, so no
    # collision is counted twice, and the join cannot multiply its rows
    placed = pl.concat(
        postcode_directory.select(pl.col(column).alias("code"), region_of())
        for column in AREA_CODES
    )
    return placed.drop_nulls().unique().filter(pl.len().over("code") == 1)

from functools import reduce

import polars as pl

# The World Bank's aggregates of economies, its regions, income groups and
# other groups, by the code of two letters or digits its Indicators API gives
# each: the 49 its list of economies, /v2/country, puts in the region
# Aggregates. An indicator lists them with the economies, and four income
# groups and Not classified with no code of three letters, so the code of two
# is what tells them apart. One the World Bank adds is taken for an economy
# until it is named here
GROUPINGS = frozenset(
    {
        *("1A", "1W", "4E", "7E", "8S", "B8", "EU", "F2", "OE", "S1", "S2", "S3"),
        *("S4", "T2", "T3", "T4", "T5", "T6", "T7", "V1", "V2", "V3", "V4", "XC"),
        *("XD", "XE", "XF", "XG", "XH", "XI", "XJ", "XL", "XM", "XN", "XO", "XP"),
        *("XQ", "XT", "XU", "XY", "Z4", "Z7", "ZF", "ZG", "ZH", "ZI", "ZJ", "ZQ"),
        "ZT",
    }
)
ECONOMY = ("economy_code", "economy_name", "economy_iso3_code")
BY_ECONOMY = ("economy_code", "year")
# A place of WHO's, by its type and code, and the sex a figure is of
BY_PLACE = ("location_type", "location_code", "year", "sex_code")
# Under-five mortality of every household, not one fifth of them by wealth
EVERY_HOUSEHOLD = "WEALTHQUINTILE_TOTL"
# Our World in Data gives no code to a grouping, nor to Kosovo, which ISO
# 3166 gives none, though it is a country
UNCODED_COUNTRY = "Kosovo"
EMISSIONS = (
    "population",
    "gdp",
    "co2",
    "co2_per_capita",
    "consumption_co2",
    "share_global_co2",
)


def development(  # noqa: PLR0913 - a build takes each input it reads
    *,
    life_expectancy: pl.LazyFrame,
    gdp_per_capita_ppp: pl.LazyFrame,
    population: pl.LazyFrame,
    fertility_rate: pl.LazyFrame,
    extreme_poverty: pl.LazyFrame,
    access_to_electricity: pl.LazyFrame,
) -> pl.LazyFrame:
    # One row an economy and year that any of the indicators gives a figure
    # for, each figure the World Bank's own, an aggregate's by its own method
    measures = {
        "life_expectancy": life_expectancy,
        "gdp_per_head": gdp_per_capita_ppp,
        "population": population,
        "fertility_rate": fertility_rate,
        "extreme_poverty": extreme_poverty,
        "electricity_access": access_to_electricity,
    }
    valued = _joined(
        frames=[
            frame.filter(pl.col("value").is_not_null()).select(
                *BY_ECONOMY, pl.col("value").alias(name)
            )
            for name, frame in measures.items()
        ],
        on=BY_ECONOMY,
    )
    # Named as the indicators name them, so one that named an economy another
    # way would give it two rows, which its primary key refuses
    economies = pl.concat([frame.select(ECONOMY) for frame in measures.values()])
    return valued.join(economies.unique(), on="economy_code", how="left").select(
        *ECONOMY,
        grouping=pl.col("economy_code").is_in(GROUPINGS),
        year="year",
        **{name: name for name in measures},
    )


def health(
    *,
    life_expectancy: pl.LazyFrame,
    healthy_life_expectancy: pl.LazyFrame,
    under_five_mortality: pl.LazyFrame,
) -> pl.LazyFrame:
    # WHO's figures as it gives them, each place by WHO's type of it, a
    # country or a grouping, and each sex by WHO's code, as its terms let a
    # table of its data be changed only in style
    measures = {
        "life_expectancy": life_expectancy,
        "healthy_life_expectancy": healthy_life_expectancy,
        "under_five_mortality": under_five_mortality.filter(
            pl.col("dim3_code") == EVERY_HOUSEHOLD
        ),
    }
    return _joined(
        frames=[
            frame.filter(pl.col("value").is_not_null()).select(
                "location_type",
                "location_code",
                "year",
                pl.col("dim1_code").alias("sex_code"),
                pl.col("value").alias(name),
            )
            for name, frame in measures.items()
        ],
        on=BY_PLACE,
    ).select(*BY_PLACE, *measures)


def emissions(*, co2_and_greenhouse_gas_emissions: pl.LazyFrame) -> pl.LazyFrame:
    # The few measures the dashboard draws, of each year any of them has
    co2 = co2_and_greenhouse_gas_emissions
    return co2.filter(pl.any_horizontal(pl.col(EMISSIONS).is_not_null())).select(
        "country",
        "iso_code",
        grouping=pl.col("iso_code").is_null() & (pl.col("country") != UNCODED_COUNTRY),
        year="year",
        **{name: name for name in EMISSIONS},
    )


def _joined(*, frames: list[pl.LazyFrame], on: tuple[str, ...]) -> pl.LazyFrame:
    return reduce(
        lambda left, right: left.join(right, on=on, how="full", coalesce=True),
        frames,
    )

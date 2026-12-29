from enum import StrEnum, auto
from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.ons_time_series import PERIOD, VALUE
from fryer.derive.periods import first_of_month

if TYPE_CHECKING:
    from collections.abc import Mapping

# The headline figures of the UK economy, each a series of an ONS time series
# dataset chosen by its id, its CDID, and kept as the ONS writes it, but for
# the producer price indices, given as their rates over twelve months, as the
# ONS's bulletins give them. The declarations state each one's series and unit


class Indicator(StrEnum):
    # A month's figure, by what it measures
    CPIH_RATE = auto()
    CPI_RATE = auto()
    RPI_RATE = auto()
    CPI_GOODS_RATE = auto()
    CPI_SERVICES_RATE = auto()
    CPI_CORE_RATE = auto()
    FOOD_CONTRIBUTION = auto()
    ALCOHOL_AND_TOBACCO_CONTRIBUTION = auto()
    CLOTHING_CONTRIBUTION = auto()
    HOUSING_CONTRIBUTION = auto()
    FURNITURE_CONTRIBUTION = auto()
    HEALTH_CONTRIBUTION = auto()
    TRANSPORT_CONTRIBUTION = auto()
    COMMUNICATION_CONTRIBUTION = auto()
    RECREATION_CONTRIBUTION = auto()
    EDUCATION_CONTRIBUTION = auto()
    RESTAURANTS_CONTRIBUTION = auto()
    MISCELLANEOUS_CONTRIBUTION = auto()
    ROUNDING_CONTRIBUTION = auto()
    UNEMPLOYMENT_RATE = auto()
    EMPLOYMENT_RATE = auto()
    INACTIVITY_RATE = auto()
    LABOUR_FORCE = auto()
    REGULAR_PAY_GROWTH = auto()
    TOTAL_PAY_GROWTH = auto()
    REAL_REGULAR_PAY_GROWTH = auto()
    REAL_TOTAL_PAY_GROWTH = auto()
    REAL_REGULAR_PAY = auto()
    VACANCIES = auto()
    CLAIMANTS = auto()
    UNEMPLOYED_PER_VACANCY = auto()
    RETAIL_VOLUME = auto()
    RETAIL_VALUE = auto()
    ONLINE_SHARE = auto()
    PPI_INPUT_RATE = auto()
    PPI_OUTPUT_RATE = auto()


class Holding(StrEnum):
    # A year's figure of the national balance sheet: the UK's net worth, each
    # sector's, and the two assets worth most
    NET_WORTH = auto()
    HOUSEHOLDS = auto()
    NON_FINANCIAL_CORPORATIONS = auto()
    FINANCIAL_CORPORATIONS = auto()
    GOVERNMENT = auto()
    NON_PROFIT_INSTITUTIONS = auto()
    LAND = auto()
    DWELLINGS = auto()


CONSUMER_PRICES: Mapping[str, Indicator] = {
    "L55O": Indicator.CPIH_RATE,
    "D7G7": Indicator.CPI_RATE,
    "CZBH": Indicator.RPI_RATE,
    "D7NM": Indicator.CPI_GOODS_RATE,
    "D7NN": Indicator.CPI_SERVICES_RATE,
    "DKO8": Indicator.CPI_CORE_RATE,
    "WUMA": Indicator.FOOD_CONTRIBUTION,
    "WUMB": Indicator.ALCOHOL_AND_TOBACCO_CONTRIBUTION,
    "WUMC": Indicator.CLOTHING_CONTRIBUTION,
    "WUMD": Indicator.HOUSING_CONTRIBUTION,
    "WUMP": Indicator.FURNITURE_CONTRIBUTION,
    "WUMQ": Indicator.HEALTH_CONTRIBUTION,
    "WUMW": Indicator.TRANSPORT_CONTRIBUTION,
    "WUMX": Indicator.COMMUNICATION_CONTRIBUTION,
    "WUNC": Indicator.RECREATION_CONTRIBUTION,
    "WUND": Indicator.EDUCATION_CONTRIBUTION,
    "WUNE": Indicator.RESTAURANTS_CONTRIBUTION,
    "WUNG": Indicator.MISCELLANEOUS_CONTRIBUTION,
    "E8PS": Indicator.ROUNDING_CONTRIBUTION,
}
LABOUR_MARKET: Mapping[str, Indicator] = {
    "MGSX": Indicator.UNEMPLOYMENT_RATE,
    "LF24": Indicator.EMPLOYMENT_RATE,
    "LF2S": Indicator.INACTIVITY_RATE,
    "MGSF": Indicator.LABOUR_FORCE,
    "KAI9": Indicator.REGULAR_PAY_GROWTH,
    "KAC3": Indicator.TOTAL_PAY_GROWTH,
    "A2FA": Indicator.REAL_REGULAR_PAY_GROWTH,
    "A3WW": Indicator.REAL_TOTAL_PAY_GROWTH,
    "A2FC": Indicator.REAL_REGULAR_PAY,
}
# Vacancies from here rather than the labour market dataset, which holds them
# too, so each indicator is read from one place
CLAIMANTS_AND_VACANCIES: Mapping[str, Indicator] = {
    "AP2Y": Indicator.VACANCIES,
    "BCJD": Indicator.CLAIMANTS,
    "JPC5": Indicator.UNEMPLOYED_PER_VACANCY,
}
RETAIL: Mapping[str, Indicator] = {
    "J5EK": Indicator.RETAIL_VOLUME,
    "J5C4": Indicator.RETAIL_VALUE,
    "MS6Y": Indicator.ONLINE_SHARE,
}
# Indices, given as their rates over twelve months
PRODUCER_PRICES: Mapping[str, Indicator] = {
    "GHIP": Indicator.PPI_INPUT_RATE,
    "GB7S": Indicator.PPI_OUTPUT_RATE,
}
BALANCE_SHEET: Mapping[str, Holding] = {
    "CGDA": Holding.NET_WORTH,
    "E45V": Holding.HOUSEHOLDS,
    "CGRV": Holding.NON_FINANCIAL_CORPORATIONS,
    "CGRU": Holding.FINANCIAL_CORPORATIONS,
    "CGRX": Holding.GOVERNMENT,
    "E45W": Holding.NON_PROFIT_INSTITUTIONS,
    "E44R": Holding.LAND,
    "E46Y": Holding.DWELLINGS,
}
# A period as the ONS reader keys it: a month as 2024-01, a quarter as
# 2024-Q1 and a year as 2024
KEYED = pl.col(PERIOD)
IS_MONTH = KEYED.str.contains("-", literal=True) & ~KEYED.str.contains(
    "Q", literal=True
)
IS_YEAR = ~KEYED.str.contains("-", literal=True)


def by_month(
    *,
    consumer_price_inflation: pl.LazyFrame,
    labour_market_statistics: pl.LazyFrame,
    claimant_count_and_vacancies: pl.LazyFrame,
    retail_sales: pl.LazyFrame,
    producer_price_inflation: pl.LazyFrame,
) -> pl.LazyFrame:
    chosen = (
        (consumer_price_inflation, CONSUMER_PRICES),
        (labour_market_statistics, LABOUR_MARKET),
        (claimant_count_and_vacancies, CLAIMANTS_AND_VACANCIES),
        (retail_sales, RETAIL),
    )
    return pl.concat(
        [
            *(
                _named(rows=_months(table=table, series=series), series=series)
                for table, series in chosen
            ),
            _named(
                rows=_annual_rates(
                    rows=_months(table=producer_price_inflation, series=PRODUCER_PRICES)
                ),
                series=PRODUCER_PRICES,
            ),
        ]
    )


def by_year(*, national_balance_sheet: pl.LazyFrame) -> pl.LazyFrame:
    rows = national_balance_sheet.filter(
        pl.col("series_id").is_in(list(BALANCE_SHEET)), IS_YEAR
    ).select("series_id", year=KEYED.cast(pl.Int64), value=VALUE)
    return _named(rows=rows, series=BALANCE_SHEET)


def _months(*, table: pl.LazyFrame, series: Mapping[str, StrEnum]) -> pl.LazyFrame:
    # Each value of the series chosen, by the first day of its month; a
    # figure of three months is kept at the month the ONS writes it at
    return table.filter(pl.col("series_id").is_in(list(series)), IS_MONTH).select(
        "series_id",
        month=first_of_month(period=KEYED),
        value=VALUE,
    )


def _annual_rates(*, rows: pl.LazyFrame) -> pl.LazyFrame:
    # Each month's index against the same month a year before, as a
    # percentage, worked out from the index as the ONS writes it, to one
    # decimal place; a month with no index a year before has no rate
    before = rows.select(
        "series_id", pl.col("month").dt.offset_by("1y"), before="value"
    )
    return rows.join(before, on=["series_id", "month"], how="inner").select(
        "series_id",
        "month",
        value=(pl.col("value") / pl.col("before") - 1) * 100,
    )


def _named(*, rows: pl.LazyFrame, series: Mapping[str, StrEnum]) -> pl.LazyFrame:
    # Every series chosen, by what it measures. One the release lacks, or
    # holds none of the periods of, is a row of no period, which the primary
    # key's checks hold, so a series the ONS drops is never left out quietly
    chosen = pl.LazyFrame(
        {
            "series_id": list(series),
            "indicator": [str(each) for each in series.values()],
        },
        schema={"series_id": pl.String, "indicator": pl.String},
    )
    return chosen.join(rows, on="series_id", how="left").drop("series_id")

from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING

import polars as pl

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

# What the money dashboard works out from the BIS's and Eurostat's panels,
# each figure from the rows readers see, never typed in
RATES = "derived.real_policy_rates"
PROPERTY = "derived.property_and_credit"
EUROPE = "derived.europe_prices_and_jobs"
# The economies whose real rates are drawn beside the one picked, by the
# BIS's codes: the United States, the euro area, the United Kingdom and Japan
LEADING = ("US", "XM", "GB", "JP")
# The first month the charts draw, before the rises of 2022, and the first
# month a rise of that cycle is looked for from
DRAWN_FROM = date(2019, 1, 1)
CYCLE_FROM = date(2021, 1, 1)
# The BIS's groups of economies in its property prices, which are no economy:
# emerging and advanced economies, the euro area and the world
PROPERTY_GROUPS = frozenset({"4T", "5R", "XM", "XW"})
# How many economies' property cycles are drawn, those of the longest series
CYCLES = 8
# The Basel Committee's guide to the countercyclical capital buffer: none at a
# credit gap of 2 points or less, the most, 2.5% of risk-weighted assets, at
# 10 or more
FULL_BUFFER_GAP = 10
# Eurostat's names of the EU's members, and of the EU's and the euro area's
# own figures
EUROPEAN_NAMES: Mapping[str, str] = {
    "EU27_2020": "European Union",
    "EA": "Euro area",
    "EA19": "Euro area of 19",
    "EA20": "Euro area of 20",
    "EA21": "Euro area of 21",
    "AT": "Austria",
    "BE": "Belgium",
    "BG": "Bulgaria",
    "CY": "Cyprus",
    "CZ": "Czechia",
    "DE": "Germany",
    "DK": "Denmark",
    "EE": "Estonia",
    "EL": "Greece",
    "ES": "Spain",
    "FI": "Finland",
    "FR": "France",
    "HR": "Croatia",
    "HU": "Hungary",
    "IE": "Ireland",
    "IT": "Italy",
    "LT": "Lithuania",
    "LU": "Luxembourg",
    "LV": "Latvia",
    "MT": "Malta",
    "NL": "Netherlands",
    "PL": "Poland",
    "PT": "Portugal",
    "RO": "Romania",
    "SE": "Sweden",
    "SI": "Slovenia",
    "SK": "Slovakia",
}
EU = "EU27_2020"
EURO_AREA = "EA"
HIGHEST, MIDDLE, LOWEST = "Highest member", "Median member", "Lowest member"


@dataclass(frozen=True, kw_only=True)
class Cycle:
    # An economy's policy rate from its low after 2020 to its peak, and its
    # real rate at its lowest since and now
    name: str
    low: float
    first_rise: date | None
    peak: float
    peak_month: date
    lowest_real: float | None
    lowest_real_month: date | None
    latest_month: date
    latest_real: float | None


@dataclass(frozen=True, kw_only=True)
class PropertyCycle:
    name: str
    peak: float
    peak_quarter: date
    latest: float
    latest_quarter: date
    credit_gap: float | None


@dataclass(frozen=True, kw_only=True)
class Spread:
    # The members furthest apart in the month the euro area's inflation peaked
    month: date
    euro_area: float
    highest: str
    highest_rate: float
    lowest: str
    lowest_rate: float


def economies(*, rates: pl.LazyFrame) -> dict[str, str]:
    # The leading economies first, then every other with a real rate since
    # the cycle began, by name, each kept by the BIS's code
    held = (
        rates.filter(pl.col("month") >= CYCLE_FROM, pl.col("real_rate").is_not_null())
        .select("area_name", "area_code")
        .unique()
        .sort("area_name")
        .collect()
    )
    named = dict(held.iter_rows())
    codes = {code: name for name, code in named.items()}
    leading = {codes[code]: code for code in LEADING if code in codes}
    return leading | named


def monthly(*, rates: pl.LazyFrame, codes: Iterable[str], measure: str) -> pl.DataFrame:
    # One measure of each economy since the charts' first month, in per cent
    # written as a share, as the charts write a share
    return (
        rates.filter(
            pl.col("area_code").is_in(list(codes)),
            pl.col("month") >= DRAWN_FROM,
            pl.col(measure).is_not_null(),
        )
        .select("month", series="area_name", rate=pl.col(measure) / 100)
        .sort("month", "series")
        .collect()
    )


def shown_economies(*, picked: str, held: Mapping[str, str]) -> list[str]:
    # The leading economies held, and the one picked, five at most
    leading = [code for code in LEADING if code in held.values()]
    return leading if picked in leading else [*leading, picked]


def rate_and_inflation(*, rates: pl.LazyFrame, code: str) -> pl.DataFrame:
    rows = rates.filter(pl.col("area_code") == code, pl.col("month") >= DRAWN_FROM)
    return (
        pl.concat(
            [
                rows.filter(pl.col(column).is_not_null()).select(
                    "month", series=pl.lit(series), rate=pl.col(column) / 100
                )
                for column, series in (
                    ("policy_rate", "Policy rate"),
                    ("inflation", "Inflation"),
                )
            ]
        )
        .sort("month", "series")
        .collect()
    )


def cycle(*, rates: pl.LazyFrame, code: str) -> Cycle | None:
    # None for an economy with no rate since the cycle began. Its rise starts
    # the month after the last at its low, every rate after which is higher
    rows = (
        rates.filter(pl.col("area_code") == code, pl.col("month") >= CYCLE_FROM)
        .sort("month")
        .collect()
    )
    if rows.is_empty():
        return None
    low = rows.select(pl.col("policy_rate").min()).item()
    last_low = rows.with_row_index().filter(pl.col("policy_rate") == low)["index"][-1]
    rising = rows.slice(last_low + 1)
    peaked = rows.slice(last_low) if rising.is_empty() else rising
    peak = peaked.select(pl.col("policy_rate").max()).item()
    real = rows.filter(pl.col("real_rate").is_not_null()).sort("real_rate", "month")
    return Cycle(
        name=rows["area_name"][0],
        low=low,
        first_rise=None if rising.is_empty() else rising["month"][0],
        peak=peak,
        peak_month=peaked.filter(pl.col("policy_rate") == peak)["month"][0],
        lowest_real=None if real.is_empty() else real["real_rate"][0],
        lowest_real_month=None if real.is_empty() else real["month"][0],
        latest_month=rows["month"][-1],
        latest_real=rows["real_rate"][-1],
    )


def newest_widest(*, frame: pl.LazyFrame, period: str, column: str) -> date | None:
    # The newest period of the twelve last that the most economies have a
    # value for, as some report later than others
    counted = (
        frame.filter(pl.col(column).is_not_null())
        .group_by(period)
        .agg(pl.len())
        .sort(period)
        .tail(12)
        .sort("len", period, descending=True)
        .collect()
    )
    return None if counted.is_empty() else counted[period][0]


def ranked(
    *,
    frame: pl.LazyFrame,
    period: str,
    column: str,
    when: date,
    excluded: Iterable[str],
) -> pl.DataFrame:
    # Every economy's value of the period, largest first, in per cent written
    # as a share where the column is a rate
    return (
        frame.filter(
            pl.col(period) == when,
            pl.col(column).is_not_null(),
            ~pl.col("area_code").is_in(list(excluded)),
        )
        .select(name="area_name", value=pl.col(column))
        .sort("value", "name", descending=[True, False])
        .collect()
    )


def property_cycles(*, property_: pl.LazyFrame) -> pl.DataFrame:
    # The real prices of the economies with the longest series, by name
    prices = property_.filter(
        pl.col("real_house_prices").is_not_null(),
        ~pl.col("area_code").is_in(list(PROPERTY_GROUPS)),
    )
    longest = (
        prices.group_by("area_code")
        .agg(pl.col("quarter").min())
        .sort("quarter", "area_code")
        .head(CYCLES)
        .select("area_code")
    )
    return (
        prices.join(longest, on="area_code")
        .select("quarter", series="area_name", index="real_house_prices")
        .sort("series", "quarter")
        .collect()
    )


def property_cycle(*, property_: pl.LazyFrame, code: str) -> PropertyCycle | None:
    # None for an economy whose real prices the BIS does not give
    rows = (
        property_.filter(
            pl.col("area_code") == code, pl.col("real_house_prices").is_not_null()
        )
        .sort("quarter")
        .collect()
    )
    if rows.is_empty():
        return None
    peak = rows.sort("real_house_prices", descending=True).row(0, named=True)
    latest = rows.row(-1, named=True)
    gaps = (
        property_.filter(
            pl.col("area_code") == code, pl.col("credit_gap").is_not_null()
        )
        .sort("quarter")
        .collect()
    )
    return PropertyCycle(
        name=latest["area_name"],
        peak=peak["real_house_prices"],
        peak_quarter=peak["quarter"],
        latest=latest["real_house_prices"],
        latest_quarter=latest["quarter"],
        credit_gap=None if gaps.is_empty() else gaps["credit_gap"][-1],
    )


def european_name(*, geo: str) -> str:
    return EUROPEAN_NAMES.get(geo, geo)


def members(*, europe: pl.LazyFrame) -> dict[str, str]:
    # The EU first, then each member by name, each kept by Eurostat's code
    held = europe.select("geo", "grouping").unique().collect()
    named = sorted(
        (geo for geo, grouping in held.iter_rows() if not grouping),
        key=lambda geo: european_name(geo=geo),
    )
    first = [EU] if EU in set(held["geo"]) else []
    return {european_name(geo=geo): geo for geo in (*first, *named)}


def dispersion(*, europe: pl.LazyFrame) -> pl.DataFrame:
    # Each month's highest, median and lowest inflation of the members, and
    # the euro area's, in per cent written as a share
    of_members = europe.filter(
        ~pl.col("grouping"),
        pl.col("month") >= DRAWN_FROM,
        pl.col("inflation").is_not_null(),
    )
    spread = of_members.group_by("month").agg(
        pl.col("inflation").max().alias(HIGHEST),
        pl.col("inflation").median().alias(MIDDLE),
        pl.col("inflation").min().alias(LOWEST),
    )
    long = spread.unpivot(index="month", variable_name="series", value_name="rate")
    area = europe.filter(
        pl.col("geo") == EURO_AREA,
        pl.col("month") >= DRAWN_FROM,
        pl.col("inflation").is_not_null(),
    ).select("month", series=pl.lit(european_name(geo=EURO_AREA)), rate="inflation")
    return (
        pl.concat([long, area])
        .with_columns(pl.col("rate") / 100)
        .sort("month", "series")
        .collect()
    )


def widest(*, europe: pl.LazyFrame) -> Spread | None:
    # None where the euro area's inflation is not given
    area = (
        europe.filter(pl.col("geo") == EURO_AREA, pl.col("inflation").is_not_null())
        .sort("inflation", "month", descending=[True, False])
        .collect()
    )
    if area.is_empty():
        return None
    month, rate = area["month"][0], area["inflation"][0]
    of_month = (
        europe.filter(
            ~pl.col("grouping"),
            pl.col("month") == month,
            pl.col("inflation").is_not_null(),
        )
        .sort("inflation", "geo", descending=[True, False])
        .collect()
    )
    if of_month.is_empty():
        return None
    return Spread(
        month=month,
        euro_area=rate,
        highest=european_name(geo=of_month["geo"][0]),
        highest_rate=of_month["inflation"][0],
        lowest=european_name(geo=of_month["geo"][-1]),
        lowest_rate=of_month["inflation"][-1],
    )


def member_lines(*, europe: pl.LazyFrame, geo: str) -> pl.DataFrame:
    rows = europe.filter(pl.col("geo") == geo, pl.col("month") >= DRAWN_FROM)
    return (
        pl.concat(
            [
                rows.filter(pl.col(column).is_not_null()).select(
                    "month", series=pl.lit(series), rate=pl.col(column) / 100
                )
                for column, series in (
                    ("inflation", "Inflation"),
                    ("unemployment", "Unemployment"),
                    ("youth_unemployment", "Unemployment under 25"),
                )
            ]
        )
        .sort("month", "series")
        .collect()
    )

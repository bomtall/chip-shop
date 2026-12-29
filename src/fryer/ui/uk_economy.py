from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING

import polars as pl

from fryer.derive.uk_economy import Holding, Indicator
from fryer.ui.charts import OTHER

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

# What the UK economy dashboard works out from its two aggregates, each figure
# from the rows readers see, never typed in. Rates are held as the ONS writes
# them, in per cent, and drawn as shares of one
BY_MONTH = "derived.economic_indicators_by_month"
BY_YEAR = "derived.balance_sheet_by_year"
PERCENT = 0.01
THOUSAND = 1_000
MILLION = 1_000_000

# The series each chart draws, by the name it is shown by, in the order of
# the palette's slots; one drawn on two charts takes one slot on both, so
# keeps its colour
PRICES: Mapping[Indicator, str] = {
    Indicator.CPIH_RATE: "CPIH",
    Indicator.CPI_RATE: "CPI",
    Indicator.RPI_RATE: "RPI",
}
GOODS_AND_SERVICES: Mapping[Indicator, str] = {
    Indicator.CPI_GOODS_RATE: "Goods",
    Indicator.CPI_SERVICES_RATE: "Services",
    Indicator.CPI_CORE_RATE: "Without energy, food, alcohol and tobacco",
}
# The divisions that hold energy, food and the services most bought, drawn
# apart, each by the ONS's name; every other division's part, and the
# rounding, is Other. The CPI's housing leaves out owner occupiers' costs
CONTRIBUTIONS: Mapping[Indicator, str] = {
    Indicator.HOUSING_CONTRIBUTION: "Housing and household services",
    Indicator.FOOD_CONTRIBUTION: "Food and soft drinks",
    Indicator.TRANSPORT_CONTRIBUTION: "Transport",
    Indicator.RESTAURANTS_CONTRIBUTION: "Restaurants and hotels",
}
FOLDED = frozenset(
    each for each in Indicator if each.endswith("_contribution")
) - frozenset(CONTRIBUTIONS)
PAY: Mapping[Indicator, str] = {
    Indicator.REGULAR_PAY_GROWTH: "Regular pay",
    Indicator.TOTAL_PAY_GROWTH: "Total pay",
    Indicator.REAL_REGULAR_PAY_GROWTH: "Regular pay after inflation",
    Indicator.REAL_TOTAL_PAY_GROWTH: "Total pay after inflation",
}
RETAIL: Mapping[Indicator, str] = {
    Indicator.RETAIL_VOLUME: "Volume",
    Indicator.RETAIL_VALUE: "Value",
}
# What shops charge for goods, first as it is in GOODS_AND_SERVICES, and
# what factories pay and charge
PRODUCERS: Mapping[Indicator, str] = {
    Indicator.CPI_GOODS_RATE: "Consumer prices of goods",
    Indicator.PPI_INPUT_RATE: "Producers' input prices",
    Indicator.PPI_OUTPUT_RATE: "Producers' output prices",
}
SECTORS: Mapping[Holding, str] = {
    Holding.HOUSEHOLDS: "Households",
    Holding.NON_FINANCIAL_CORPORATIONS: "Non-financial corporations",
    Holding.FINANCIAL_CORPORATIONS: "Financial corporations",
    Holding.GOVERNMENT: "Government",
    Holding.NON_PROFIT_INSTITUTIONS: "Non-profit institutions",
}
# The Beveridge curve's periods, each from its first month: before the
# financial crisis, from it to the pandemic, the pandemic, and since
ERAS: Mapping[str, date] = {
    "2001 to 2007": date(2001, 1, 1),
    "2008 to 2019": date(2008, 1, 1),
    "2020 and 2021": date(2020, 1, 1),
    "Since 2022": date(2022, 1, 1),
}
# Real pay's trend is fitted to the months before the financial crisis
TREND_ENDS = date(2008, 1, 1)
PAY_SERIES, TREND_SERIES = "Real regular pay", "Its 2000 to 2007 trend"
# The months a line is fitted to, at the fewest
LINE = 2
TEN_YEARS = 10
# A year's balance sheet is of its end, so a month before its December is
# of the year before
DECEMBER = 12


@dataclass(frozen=True, kw_only=True)
class Dated:
    # A figure and the month it is of
    month: date
    value: float


@dataclass(frozen=True, kw_only=True)
class Part:
    # What one group of prices added to a month's inflation, in points
    name: str
    points: float


def of(*, frame: pl.LazyFrame, indicator: Indicator) -> pl.LazyFrame:
    return frame.filter(pl.col("indicator") == indicator).select("month", "value")


def months_held(*, by_month: pl.LazyFrame, indicator: Indicator) -> tuple[date, ...]:
    held = of(frame=by_month, indicator=indicator).select("month").collect()
    return tuple(sorted(held["month"]))


def newest_at(
    *, by_month: pl.LazyFrame, indicator: Indicator, month: date
) -> Dated | None:
    # The newest figure of the month asked or before, as each dataset's
    # newest month differs; None of none
    newest = (
        of(frame=by_month, indicator=indicator)
        .filter(pl.col("month") <= month)
        .sort("month")
        .tail(1)
        .collect()
    )
    if newest.is_empty():
        return None
    row = newest.row(0, named=True)
    return Dated(month=row["month"], value=row["value"])


def year_before(
    *, by_month: pl.LazyFrame, indicator: Indicator, month: date
) -> float | None:
    before = (
        of(frame=by_month, indicator=indicator)
        .filter(pl.col("month") == date(month.year - 1, month.month, 1))
        .collect()
    )
    return None if before.is_empty() else before["value"].item()


def drawn(
    *,
    by_month: pl.LazyFrame,
    shown: Mapping[Indicator, str],
    since: date,
    scale: float,
) -> pl.DataFrame:
    # The series shown, from the month given, each value times scale, as a
    # rate in per cent is drawn as a share of one
    return (
        by_month.filter(
            pl.col("indicator").is_in([str(each) for each in shown]),
            pl.col("month") >= since,
        )
        .select(
            "month",
            series=pl.col("indicator").replace_strict(
                {str(each): name for each, name in shown.items()}
            ),
            value=pl.col("value") * scale,
        )
        .sort("month", "series")
        .collect()
    )


def contributions(*, by_month: pl.LazyFrame, since: date) -> pl.DataFrame:
    # Each month's CPI rate in its parts, the divisions not drawn apart and
    # the rounding summed as Other, so the parts still sum to the rate
    names = {str(each): name for each, name in CONTRIBUTIONS.items()} | {
        str(each): OTHER for each in FOLDED
    }
    return (
        by_month.filter(
            pl.col("indicator").is_in(list(names)), pl.col("month") >= since
        )
        .group_by("month", series=pl.col("indicator").replace_strict(names))
        .agg(points=pl.col("value").sum())
        .sort("month", "series")
        .collect()
    )


def parts_of(*, by_month: pl.LazyFrame, month: date) -> tuple[Part, ...]:
    # The month's parts, the largest first
    parts = contributions(by_month=by_month, since=month).filter(
        pl.col("month") == month
    )
    return tuple(
        Part(name=row["series"], points=row["points"])
        for row in parts.sort("points", descending=True).iter_rows(named=True)
    )


def beveridge(*, by_month: pl.LazyFrame, since: date) -> pl.DataFrame:
    # Unemployment against vacancies, each as a share of the labour force,
    # month by month: both of three months, written at the middle one
    rate = of(frame=by_month, indicator=Indicator.UNEMPLOYMENT_RATE)
    vacancies = of(frame=by_month, indicator=Indicator.VACANCIES)
    force = of(frame=by_month, indicator=Indicator.LABOUR_FORCE)
    eras = pl.LazyFrame(
        {"series": list(ERAS), "month": list(ERAS.values())},
        schema={"series": pl.String, "month": pl.Date},
    )
    joined = (
        rate.join(vacancies, on="month", suffix="_vacancies")
        .join(force, on="month", suffix="_force")
        .filter(pl.col("month") >= since)
        .sort("month")
    )
    return (
        joined.join_asof(eras, on="month", strategy="backward")
        .drop_nulls("series")
        .select(
            "month",
            "series",
            unemployment=pl.col("value") * PERCENT,
            vacancy_rate=pl.col("value_vacancies") / pl.col("value_force"),
        )
        .collect()
    )


@dataclass(frozen=True, kw_only=True)
class Tightest:
    # The month of a Beveridge curve with the most vacancies against the
    # labour force, and its unemployment then, each a share of it
    month: date
    unemployment: float
    vacancy_rate: float


def tightest(*, curve: pl.DataFrame) -> Tightest | None:
    # The first such month, if two share it; None of no month
    if curve.is_empty():
        return None
    row = curve.sort("vacancy_rate", "month", descending=[True, False]).row(
        0, named=True
    )
    return Tightest(
        month=row["month"],
        unemployment=row["unemployment"],
        vacancy_rate=row["vacancy_rate"],
    )


@dataclass(frozen=True, kw_only=True)
class Growth:
    # A constant growth fitted to the logarithm of pay: where it is in
    # January 2000, and how far it rises a month
    start: float
    monthly: float


def pay_trend(*, by_month: pl.LazyFrame, since: date) -> pl.DataFrame:
    # Real regular pay and the trend of its months before 2008, a constant
    # growth fitted to them by least squares, carried on; without two months
    # before 2008 to fit, the pay alone
    pay = of(frame=by_month, indicator=Indicator.REAL_REGULAR_PAY).collect()
    held = pay.filter(pl.col("month") >= since).select(
        "month", series=pl.lit(PAY_SERIES), pay="value"
    )
    growth = _growth(pay=pay.filter(pl.col("month") < TREND_ENDS))
    if growth is None:
        return held
    since_2000 = _months_since_2000(month=pl.col("month"))
    trend = held.select(
        "month",
        series=pl.lit(TREND_SERIES),
        pay=(growth.start + growth.monthly * since_2000).exp(),
    )
    return pl.concat([held, trend]).sort("month", "series")


def _growth(*, pay: pl.DataFrame) -> Growth | None:
    # The intercept and slope of the logarithm of pay against its month
    if pay.height < LINE:
        return None
    fit = pay.select(
        month=_months_since_2000(month=pl.col("month")).cast(pl.Float64),
        logged=pl.col("value").log(),
    )
    month, logged = pl.col("month"), pl.col("logged")
    slope = pl.cov(month, logged) / month.var()
    fitted = fit.select(start=logged.mean() - slope * month.mean(), monthly=slope)
    row = fitted.row(0, named=True)
    return Growth(start=row["start"], monthly=row["monthly"])


def _months_since_2000(*, month: pl.Expr) -> pl.Expr:
    return (month.dt.year() - 2000) * 12 + month.dt.month() - 1


def trend_gap(*, by_month: pl.LazyFrame, month: date) -> float | None:
    # Real pay against its trend at a month, as a share of the trend, worked
    # out whichever year the charts start at; None where the pay is not held
    # then, or no trend is fitted
    at = pay_trend(by_month=by_month, since=month).filter(pl.col("month") == month)
    pay, trend = (
        at.filter(pl.col("series") == series)["pay"]
        for series in (PAY_SERIES, TREND_SERIES)
    )
    if pay.is_empty() or trend.is_empty():
        return None
    return pay.item() / trend.item() - 1


def sectors(*, by_year: pl.LazyFrame, since: int) -> pl.DataFrame:
    return (
        by_year.filter(
            pl.col("indicator").is_in([str(each) for each in SECTORS]),
            pl.col("year") >= since,
        )
        .select(
            "year",
            series=pl.col("indicator").replace_strict(
                {str(each): name for each, name in SECTORS.items()}
            ),
            net_worth=pl.col("value") * MILLION,
        )
        .sort("year", "series")
        .collect()
    )


@dataclass(frozen=True, kw_only=True)
class NetWorth:
    # A year's balance sheet, in pounds
    year: int
    total: float
    households: float
    land_share: float


def net_worth(*, by_year: pl.LazyFrame, month: date) -> NetWorth | None:
    # The newest year ended by the month, of those holding the total, the
    # households' part and land; None of none
    ended = by_year.filter(
        pl.col("year") <= (month.year if month.month == DECEMBER else month.year - 1)
    )
    newest = (
        _holding(frame=ended, holding=Holding.NET_WORTH, name="total")
        .join(
            _holding(frame=ended, holding=Holding.HOUSEHOLDS, name="households"),
            on="year",
        )
        .join(_holding(frame=ended, holding=Holding.LAND, name="land"), on="year")
        .sort("year")
        .tail(1)
        .collect()
    )
    if newest.is_empty():
        return None
    row = newest.row(0, named=True)
    return NetWorth(
        year=row["year"],
        total=row["total"] * MILLION,
        households=row["households"] * MILLION,
        land_share=row["land"] / row["total"],
    )


def _holding(*, frame: pl.LazyFrame, holding: Holding, name: str) -> pl.LazyFrame:
    return frame.filter(pl.col("indicator") == holding).select(
        "year", pl.col("value").alias(name)
    )


def peak(*, frame: pl.DataFrame, series: str) -> Dated | None:
    # The highest of a series drawn, the first month of it if held twice
    held = frame.filter(pl.col("series") == series).sort(
        "value", "month", descending=[True, False]
    )
    if held.is_empty():
        return None
    row = held.row(0, named=True)
    return Dated(month=row["month"], value=row["value"])


def since_choices(*, months: Sequence[date]) -> tuple[str, ...]:
    # The years a chart may start at: ten before the newest first, or the
    # first held if fewer, then every year held, newest first
    years = sorted({month.year for month in months}, reverse=True)
    first = max(years[0] - TEN_YEARS, years[-1])
    every = range(years[0], years[-1] - 1, -1)
    return tuple(
        str(year) for year in (first, *(year for year in every if year != first))
    )


def trillions(*, value: float) -> str:
    # As the ONS writes the balance sheet's totals
    return f"£{value / 1e12:,.1f} trillion"

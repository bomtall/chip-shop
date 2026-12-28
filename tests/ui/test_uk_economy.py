from datetime import date
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.derive.uk_economy import Holding, Indicator
from fryer.ui.uk_economy import (
    CONTRIBUTIONS,
    FOLDED,
    OTHER,
    PAY_SERIES,
    PERCENT,
    PRICES,
    SECTORS,
    TREND_SERIES,
    Dated,
    NetWorth,
    Part,
    beveridge,
    contributions,
    drawn,
    months_held,
    net_worth,
    newest_at,
    parts_of,
    pay_trend,
    peak,
    sectors,
    since_choices,
    tightest,
    trend_gap,
    trillions,
    year_before,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

# An indicator, a month and its value, as the monthly aggregate holds them
type Row = tuple[Indicator, date, float]
JANUARY, FEBRUARY = date(2024, 1, 1), date(2024, 2, 1)


def _by_month(*, rows: Sequence[Row]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "indicator": [str(indicator) for indicator, _, _ in rows],
            "month": [month for _, month, _ in rows],
            "value": [value for _, _, value in rows],
        },
        schema={"indicator": pl.String, "month": pl.Date, "value": pl.Float64},
    )


def _by_year(*, rows: Sequence[tuple[Holding, int, float]]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "indicator": [str(holding) for holding, _, _ in rows],
            "year": [year for _, year, _ in rows],
            "value": [value for _, _, value in rows],
        },
        schema={"indicator": pl.String, "year": pl.Int64, "value": pl.Float64},
    )


def test_series_are_drawn_by_name_from_the_month_given_and_scaled() -> None:
    frame = _by_month(
        rows=[
            (Indicator.CPI_RATE, date(2023, 12, 1), 4.0),
            (Indicator.CPI_RATE, JANUARY, 4.2),
            (Indicator.RPI_RATE, JANUARY, 5.0),
            (Indicator.VACANCIES, JANUARY, 900.0),
        ]
    )

    shown = drawn(by_month=frame, shown=PRICES, since=JANUARY, scale=PERCENT)

    assert shown.rows() == [
        (JANUARY, "CPI", pytest.approx(0.042)),
        (JANUARY, "RPI", pytest.approx(0.05)),
    ]


def test_the_divisions_not_drawn_apart_are_summed_as_other() -> None:
    folded = sorted(FOLDED)
    frame = _by_month(
        rows=[
            (Indicator.HOUSING_CONTRIBUTION, JANUARY, 1.5),
            (Indicator.FOOD_CONTRIBUTION, JANUARY, 0.8),
            (Indicator(folded[0]), JANUARY, 0.25),
            (Indicator(folded[1]), JANUARY, -0.05),
            (Indicator.CPI_RATE, JANUARY, 2.5),
        ]
    )

    parts = contributions(by_month=frame, since=JANUARY)

    assert dict(zip(parts["series"], parts["points"], strict=True)) == {
        CONTRIBUTIONS[Indicator.HOUSING_CONTRIBUTION]: 1.5,
        CONTRIBUTIONS[Indicator.FOOD_CONTRIBUTION]: 0.8,
        OTHER: pytest.approx(0.2),
    }
    assert Indicator.ROUNDING_CONTRIBUTION in FOLDED
    assert not FOLDED & set(CONTRIBUTIONS)


def test_a_month_s_parts_are_given_largest_first() -> None:
    frame = _by_month(
        rows=[
            (Indicator.FOOD_CONTRIBUTION, JANUARY, 0.8),
            (Indicator.TRANSPORT_CONTRIBUTION, JANUARY, 1.1),
            (Indicator.FOOD_CONTRIBUTION, FEBRUARY, 2.0),
        ]
    )

    assert parts_of(by_month=frame, month=JANUARY) == (
        Part(name="Transport", points=1.1),
        Part(name="Food and soft drinks", points=0.8),
    )


def test_the_newest_figure_at_a_month_and_the_one_a_year_before() -> None:
    frame = _by_month(
        rows=[
            (Indicator.UNEMPLOYMENT_RATE, date(2023, 1, 1), 4.0),
            (Indicator.UNEMPLOYMENT_RATE, JANUARY, 4.2),
            (Indicator.UNEMPLOYMENT_RATE, date(2024, 3, 1), 4.4),
        ]
    )

    assert newest_at(
        by_month=frame, indicator=Indicator.UNEMPLOYMENT_RATE, month=FEBRUARY
    ) == Dated(month=JANUARY, value=4.2)
    assert (
        newest_at(
            by_month=frame,
            indicator=Indicator.UNEMPLOYMENT_RATE,
            month=date(2022, 1, 1),
        )
        is None
    )
    rate = Indicator.UNEMPLOYMENT_RATE
    assert year_before(by_month=frame, indicator=rate, month=JANUARY) == (
        pytest.approx(4.0)
    )
    assert year_before(by_month=frame, indicator=rate, month=FEBRUARY) is None
    assert months_held(by_month=frame, indicator=rate) == (
        date(2023, 1, 1),
        JANUARY,
        date(2024, 3, 1),
    )


def test_the_beveridge_curve_sets_both_against_the_labour_force_by_period() -> None:
    rows: list[Row] = []
    for month, rate, vacancies in (
        (date(2000, 6, 1), 5.0, 600.0),
        (date(2006, 6, 1), 5.5, 620.0),
        (date(2022, 6, 1), 3.8, 1300.0),
        (date(2023, 6, 1), 4.2, None),
    ):
        rows.append((Indicator.UNEMPLOYMENT_RATE, month, rate))
        rows.append((Indicator.LABOUR_FORCE, month, 32_000.0))
        if vacancies is not None:
            rows.append((Indicator.VACANCIES, month, vacancies))

    curve = beveridge(by_month=_by_month(rows=rows), since=date(1990, 1, 1))

    # Before the first period's start, and without vacancies, a month is left out
    assert curve.rows() == [
        (date(2006, 6, 1), "2001 to 2007", 0.055, pytest.approx(620 / 32_000)),
        (date(2022, 6, 1), "Since 2022", pytest.approx(0.038), 1300 / 32_000),
    ]
    found = tightest(curve=curve)
    assert found is not None
    assert (found.month, found.vacancy_rate) == (date(2022, 6, 1), 1300 / 32_000)
    assert found.unemployment == pytest.approx(0.038)
    assert tightest(curve=curve.clear()) is None


def test_real_pay_s_trend_is_its_growth_before_2008_carried_on() -> None:
    # Pay growing by 1% a month to 2007, then flat
    grown = [
        (Indicator.REAL_REGULAR_PAY, date(2000 + n // 12, n % 12 + 1, 1), 400 * 1.01**n)
        for n in range(0, 96, 12)
    ]
    later = date(2010, 1, 1)
    frame = _by_month(rows=[*grown, (Indicator.REAL_REGULAR_PAY, later, 400.0)])

    trend = pay_trend(by_month=frame, since=date(2000, 1, 1))

    drawn_at = trend.filter(pl.col("month") == later)
    assert dict(zip(drawn_at["series"], drawn_at["pay"], strict=True)) == {
        PAY_SERIES: 400.0,
        TREND_SERIES: pytest.approx(400 * 1.01**120),
    }
    assert trend_gap(trend=trend, month=later) == pytest.approx(1 / 1.01**120 - 1)
    assert trend_gap(trend=trend, month=date(2011, 1, 1)) is None


def test_without_two_months_before_2008_real_pay_has_no_trend() -> None:
    frame = _by_month(
        rows=[
            (Indicator.REAL_REGULAR_PAY, date(2007, 1, 1), 450.0),
            (Indicator.REAL_REGULAR_PAY, JANUARY, 480.0),
        ]
    )

    trend = pay_trend(by_month=frame, since=date(2020, 1, 1))

    assert trend.rows() == [(JANUARY, PAY_SERIES, 480.0)]


def test_each_sector_s_net_worth_is_drawn_in_pounds() -> None:
    frame = _by_year(
        rows=[
            (Holding.HOUSEHOLDS, 2024, 10_000_000.0),
            (Holding.GOVERNMENT, 2024, -500_000.0),
            (Holding.GOVERNMENT, 2019, -400_000.0),
            (Holding.LAND, 2024, 6_000_000.0),
        ]
    )

    held = sectors(by_year=frame, since=2020)

    assert held.rows() == [
        (2024, SECTORS[Holding.GOVERNMENT], -5e11),
        (2024, SECTORS[Holding.HOUSEHOLDS], 1e13),
    ]


def test_the_newest_year_s_net_worth_and_land_s_share_of_it() -> None:
    frame = _by_year(
        rows=[
            (Holding.NET_WORTH, 2024, 12_000_000.0),
            (Holding.NET_WORTH, 2025, 13_500_000.0),
            (Holding.HOUSEHOLDS, 2025, 11_000_000.0),
            (Holding.LAND, 2025, 6_750_000.0),
        ]
    )

    assert net_worth(by_year=frame) == NetWorth(
        year=2025, total=1.35e13, households=1.1e13, land_share=0.5
    )
    assert net_worth(by_year=frame.clear()) is None
    assert trillions(value=1.35e13) == "£13.5 trillion"


def test_a_series_peak_is_its_first_month_at_its_highest() -> None:
    frame = pl.DataFrame(
        {
            "month": [JANUARY, FEBRUARY, date(2024, 3, 1)],
            "series": ["CPI"] * 3,
            "value": [0.05, 0.05, 0.04],
        }
    )

    assert peak(frame=frame, series="CPI") == Dated(month=JANUARY, value=0.05)
    assert peak(frame=frame, series="RPI") is None


@pytest.mark.parametrize(
    ("months", "first"),
    [((date(1989, 1, 1), date(2026, 11, 1)), "2016"), ((JANUARY,), "2024")],
)
def test_charts_start_ten_years_before_the_newest_or_at_the_first(
    months: tuple[date, ...], first: str
) -> None:
    choices = since_choices(months=months)

    assert choices[0] == first
    assert len(choices) == len(set(choices)) == months[-1].year - months[0].year + 1
    assert choices[1:] == tuple(sorted(choices[1:], reverse=True))

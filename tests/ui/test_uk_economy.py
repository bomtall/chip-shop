from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.derive.uk_economy import Holding, Indicator
from fryer.ui.charts import OTHER
from fryer.ui.uk_economy import (
    CONTRIBUTIONS,
    FOLDED,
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

JANUARY, FEBRUARY = date(2024, 1, 1), date(2024, 2, 1)


@dataclass(frozen=True, kw_only=True)
class Monthly:
    # A row of the monthly aggregate
    indicator: Indicator
    month: date
    value: float


@dataclass(frozen=True, kw_only=True)
class Yearly:
    # A row of the yearly aggregate
    holding: Holding
    year: int
    value: float


def _by_month(*, rows: Sequence[Monthly]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "indicator": [str(row.indicator) for row in rows],
            "month": [row.month for row in rows],
            "value": [row.value for row in rows],
        },
        schema={"indicator": pl.String, "month": pl.Date, "value": pl.Float64},
    )


def _by_year(*, rows: Sequence[Yearly]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "indicator": [str(row.holding) for row in rows],
            "year": [row.year for row in rows],
            "value": [row.value for row in rows],
        },
        schema={"indicator": pl.String, "year": pl.Int64, "value": pl.Float64},
    )


def test_series_are_drawn_by_name_from_the_month_given_and_scaled() -> None:
    frame = _by_month(
        rows=[
            Monthly(indicator=Indicator.CPI_RATE, month=date(2023, 12, 1), value=4.0),
            Monthly(indicator=Indicator.CPI_RATE, month=JANUARY, value=4.2),
            Monthly(indicator=Indicator.RPI_RATE, month=JANUARY, value=5.0),
            Monthly(indicator=Indicator.VACANCIES, month=JANUARY, value=900.0),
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
            Monthly(indicator=Indicator.HOUSING_CONTRIBUTION, month=JANUARY, value=1.5),
            Monthly(indicator=Indicator.FOOD_CONTRIBUTION, month=JANUARY, value=0.8),
            Monthly(indicator=Indicator(folded[0]), month=JANUARY, value=0.25),
            Monthly(indicator=Indicator(folded[1]), month=JANUARY, value=-0.05),
            Monthly(indicator=Indicator.CPI_RATE, month=JANUARY, value=2.5),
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
            Monthly(indicator=Indicator.FOOD_CONTRIBUTION, month=JANUARY, value=0.8),
            Monthly(
                indicator=Indicator.TRANSPORT_CONTRIBUTION, month=JANUARY, value=1.1
            ),
            Monthly(indicator=Indicator.FOOD_CONTRIBUTION, month=FEBRUARY, value=2.0),
        ]
    )

    assert parts_of(by_month=frame, month=JANUARY) == (
        Part(name="Transport", points=1.1),
        Part(name="Food and soft drinks", points=0.8),
    )


def test_the_newest_figure_at_a_month_and_the_one_a_year_before() -> None:
    frame = _by_month(
        rows=[
            Monthly(
                indicator=Indicator.UNEMPLOYMENT_RATE, month=date(2023, 1, 1), value=4.0
            ),
            Monthly(indicator=Indicator.UNEMPLOYMENT_RATE, month=JANUARY, value=4.2),
            Monthly(
                indicator=Indicator.UNEMPLOYMENT_RATE, month=date(2024, 3, 1), value=4.4
            ),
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
    june = [date(2000, 6, 1), date(2006, 6, 1), date(2022, 6, 1), date(2023, 6, 1)]
    rows = [
        *(
            Monthly(indicator=Indicator.UNEMPLOYMENT_RATE, month=month, value=rate)
            for month, rate in zip(june, [5.0, 5.5, 3.8, 4.2], strict=True)
        ),
        *(
            Monthly(indicator=Indicator.LABOUR_FORCE, month=month, value=32_000.0)
            for month in june
        ),
        *(
            Monthly(indicator=Indicator.VACANCIES, month=month, value=vacancies)
            for month, vacancies in zip(june[:3], [600.0, 620.0, 1300.0], strict=True)
        ),
    ]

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


def _real_pay(*, month: date, value: float) -> Monthly:
    return Monthly(indicator=Indicator.REAL_REGULAR_PAY, month=month, value=value)


def test_real_pay_s_trend_is_its_growth_before_2008_carried_on() -> None:
    # Pay growing by 1% a month to 2007, then flat
    grown = [
        _real_pay(month=date(2000 + n // 12, n % 12 + 1, 1), value=400 * 1.01**n)
        for n in range(0, 96, 12)
    ]
    later = date(2010, 1, 1)
    frame = _by_month(rows=[*grown, _real_pay(month=later, value=400.0)])

    trend = pay_trend(by_month=frame, since=date(2000, 1, 1))

    drawn_at = trend.filter(pl.col("month") == later)
    assert dict(zip(drawn_at["series"], drawn_at["pay"], strict=True)) == {
        PAY_SERIES: 400.0,
        TREND_SERIES: pytest.approx(400 * 1.01**120),
    }
    assert trend_gap(by_month=frame, month=later) == pytest.approx(1 / 1.01**120 - 1)
    assert trend_gap(by_month=frame, month=date(2011, 1, 1)) is None


def test_real_pay_s_gap_from_its_trend_is_of_any_month_held() -> None:
    # Pay flat before 2008, then 10% below it. Worked out from every month
    # held, as the text's month may be before the year the charts start at
    frame = _by_month(
        rows=[
            _real_pay(month=date(2000, 1, 1), value=400.0),
            _real_pay(month=date(2001, 1, 1), value=400.0),
            _real_pay(month=JANUARY, value=360.0),
        ]
    )

    assert trend_gap(by_month=frame, month=JANUARY) == pytest.approx(-0.1)


def test_without_two_months_before_2008_real_pay_has_no_trend() -> None:
    frame = _by_month(
        rows=[
            _real_pay(month=date(2007, 1, 1), value=450.0),
            _real_pay(month=JANUARY, value=480.0),
        ]
    )

    trend = pay_trend(by_month=frame, since=date(2020, 1, 1))

    assert trend.rows() == [(JANUARY, PAY_SERIES, 480.0)]


def test_each_sector_s_net_worth_is_drawn_in_pounds() -> None:
    frame = _by_year(
        rows=[
            Yearly(holding=Holding.HOUSEHOLDS, year=2024, value=10_000_000.0),
            Yearly(holding=Holding.GOVERNMENT, year=2024, value=-500_000.0),
            Yearly(holding=Holding.GOVERNMENT, year=2019, value=-400_000.0),
            Yearly(holding=Holding.LAND, year=2024, value=6_000_000.0),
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
            Yearly(holding=Holding.NET_WORTH, year=2024, value=12_000_000.0),
            Yearly(holding=Holding.NET_WORTH, year=2025, value=13_500_000.0),
            Yearly(holding=Holding.HOUSEHOLDS, year=2025, value=11_000_000.0),
            Yearly(holding=Holding.LAND, year=2025, value=6_750_000.0),
        ]
    )

    assert net_worth(by_year=frame, month=date(2026, 11, 1)) == NetWorth(
        year=2025, total=1.35e13, households=1.1e13, land_share=0.5
    )
    assert net_worth(by_year=frame.clear(), month=date(2026, 11, 1)) is None
    assert trillions(value=1.35e13) == "£13.5 trillion"


@pytest.mark.parametrize(
    ("month", "year"),
    [
        (date(2026, 12, 1), 2025),
        (date(2025, 12, 1), 2025),
        (date(2025, 11, 1), 2024),
        (date(2024, 11, 1), None),
    ],
)
def test_the_net_worth_is_of_the_newest_year_ended_by_the_month(
    month: date, year: int | None
) -> None:
    # A year is of its end, and the newest held with all three figures, so
    # 2026's total alone is not said
    frame = _by_year(
        rows=[
            *(
                Yearly(holding=Holding.NET_WORTH, year=held, value=10.0)
                for held in (2024, 2025, 2026)
            ),
            *(
                Yearly(holding=holding, year=held, value=5.0)
                for holding in (Holding.HOUSEHOLDS, Holding.LAND)
                for held in (2024, 2025)
            ),
        ]
    )

    worth = net_worth(by_year=frame, month=month)

    assert (None if worth is None else worth.year) == year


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

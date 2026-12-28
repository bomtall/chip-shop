from datetime import date
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.derive.uk_economy import (
    BALANCE_SHEET,
    CLAIMANTS_AND_VACANCIES,
    CONSUMER_PRICES,
    LABOUR_MARKET,
    PRODUCER_PRICES,
    RETAIL,
    Holding,
    Indicator,
    by_month,
    by_year,
)
from tests.examples.golden import declared_table

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

BY_MONTH = "derived.economic_indicators_by_month"
BY_YEAR = "derived.balance_sheet_by_year"


# A series id, a period as the ONS reader keys it, and its value
type Value = tuple[str, str, float]


def _series(*, values: Sequence[Value]) -> pl.LazyFrame:
    # The columns of an ONS time series table the builds read
    return pl.LazyFrame(
        {
            "series_id": [series for series, _, _ in values],
            "period": [period for _, period, _ in values],
            "value": [value for _, _, value in values],
        },
        schema={"series_id": pl.String, "period": pl.String, "value": pl.Float64},
    )


def _every(*, series: Mapping[str, object], period: str) -> list[Value]:
    return [(each, period, 1.0) for each in series]


def _monthly(
    *,
    consumer: Sequence[Value] | None = None,
    producer: Sequence[Value] | None = None,
) -> pl.DataFrame:
    # Each dataset holding a month of every series chosen, unless given
    month = "2025-01"
    return (
        by_month(
            consumer_price_inflation=_series(
                values=consumer or _every(series=CONSUMER_PRICES, period=month)
            ),
            labour_market_statistics=_series(
                values=_every(series=LABOUR_MARKET, period=month)
            ),
            claimant_count_and_vacancies=_series(
                values=_every(series=CLAIMANTS_AND_VACANCIES, period=month)
            ),
            retail_sales=_series(values=_every(series=RETAIL, period=month)),
            producer_price_inflation=_series(
                values=producer
                or [
                    (each, period, 100.0)
                    for each in PRODUCER_PRICES
                    for period in ("2024-01", month)
                ]
            ),
        )
        .collect()
        .sort("indicator", "month")
    )


def test_each_series_chosen_is_kept_by_what_it_measures_at_its_month() -> None:
    built = _monthly()

    assert set(built["indicator"]) == {str(each) for each in Indicator}
    assert built["month"].unique().to_list() == [date(2025, 1, 1)]
    assert built.columns == list(declared_table(asset=BY_MONTH).columns)


def test_only_the_months_of_a_series_are_kept() -> None:
    consumer = [
        *_every(series=CONSUMER_PRICES, period="2025-01"),
        ("D7G7", "2025", 3.4),
        ("D7G7", "2025-Q1", 3.1),
        ("D7G7", "2025-02", 3.0),
    ]

    built = _monthly(consumer=consumer).filter(pl.col("indicator") == "cpi_rate")

    assert built.select("month", "value").rows() == [
        (date(2025, 1, 1), 1.0),
        (date(2025, 2, 1), 3.0),
    ]


def test_a_series_not_chosen_is_left_out() -> None:
    consumer = [
        *_every(series=CONSUMER_PRICES, period="2025-01"),
        ("0A2B", "2025-01", 9),
    ]

    built = _monthly(consumer=consumer)

    assert built.height == len(Indicator)


@pytest.mark.parametrize(
    "periods", [(), ("2025", "2025-Q1")], ids=["missing", "without a month"]
)
def test_a_series_the_release_lacks_is_a_row_of_no_month(
    periods: tuple[str, ...],
) -> None:
    # Which the primary key's checks hold, so it is never left out quietly
    consumer = [
        *(
            value
            for value in _every(series=CONSUMER_PRICES, period="2025-01")
            if value[0] != "D7G7"
        ),
        *(("D7G7", period, 3.0) for period in periods),
    ]

    built = _monthly(consumer=consumer).filter(pl.col("indicator") == "cpi_rate")

    assert built.rows() == [("cpi_rate", None, None)]


def test_producer_prices_are_given_as_rates_over_twelve_months() -> None:
    producer = [
        ("GHIP", "2024-01", 120.0),
        ("GHIP", "2024-02", 125.0),
        ("GHIP", "2025-01", 132.0),
        ("GB7S", "2024-12", 100.0),
        ("GB7S", "2025-01", 95.0),
        ("GB7S", "2025-12", 103.0),
    ]

    built = _monthly(producer=producer).filter(
        pl.col("indicator").str.starts_with("ppi")
    )

    # A month with no index a year before has no rate
    assert built.select("indicator", "month").rows() == [
        ("ppi_input_rate", date(2025, 1, 1)),
        ("ppi_output_rate", date(2025, 12, 1)),
    ]
    assert built["value"].to_list() == pytest.approx([10.0, 3.0])


def test_the_balance_sheet_keeps_each_year_of_the_series_chosen() -> None:
    sheet = [
        *((each, "2025", 2.0) for each in BALANCE_SHEET),
        ("CGDA", "2024", 1.5),
        ("CGDA", "2025-Q1", 1.0),
        ("0N2B", "2025", 9.0),
    ]

    built = by_year(national_balance_sheet=_series(values=sheet)).collect()

    assert set(built["indicator"]) == {str(each) for each in Holding}
    assert built.filter(pl.col("indicator") == "net_worth").sort("year").rows() == [
        ("net_worth", 2024, 1.5),
        ("net_worth", 2025, 2.0),
    ]
    assert built.columns == list(declared_table(asset=BY_YEAR).columns)

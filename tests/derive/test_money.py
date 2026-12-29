from datetime import date
from typing import TYPE_CHECKING

import polars as pl

from fryer.derive.money import (
    BIS_GROUPINGS,
    europe,
    property_and_credit,
    real_policy_rates,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

FIXTURELAND = "ZZA: Fixtureland"
YEAR_ON_YEAR = "year_on_year_changes_in_per_cent"
INDEX = "index_2010_100"


def _bis(*, columns: Mapping[str, Sequence[object]]) -> pl.LazyFrame:
    # Every BIS column read is text but the value
    return pl.LazyFrame(
        dict(columns),
        schema={
            name: pl.Float64 if name == "obs_value" else pl.String for name in columns
        },
    )


def _rates() -> pl.LazyFrame:
    return _bis(
        columns={
            "freq": ["monthly", "monthly", "daily", "monthly"],
            "ref_area": [FIXTURELAND, FIXTURELAND, FIXTURELAND, "ZZB: Fixture Bay"],
            "time_period": ["2024-05", "2024-06", "2024-06-03", "2024-05"],
            "obs_value": [4.25, 4.0, 4.0, None],
        }
    )


def _prices() -> pl.LazyFrame:
    return _bis(
        columns={
            "freq": ["monthly", "monthly", "monthly", "annual"],
            "ref_area": [FIXTURELAND] * 4,
            "unit_measure": [YEAR_ON_YEAR, INDEX, YEAR_ON_YEAR, YEAR_ON_YEAR],
            "time_period": ["2024-05", "2024-05", "2024-07", "2024"],
            "obs_value": [2.25, 131.4, 1.5, 2.0],
        }
    )


def test_a_policy_rate_less_inflation_is_its_real_rate_each_month() -> None:
    built = (
        real_policy_rates(
            central_bank_policy_rates=_rates(), long_consumer_prices=_prices()
        )
        .collect()
        .sort("month")
    )

    # Of months alone, a day's rate and a year's prices left out, and a month
    # without inflation kept, as it has a policy rate
    assert built.rows() == [
        ("ZZA", date(2024, 5, 1), "Fixtureland", 4.25, 2.25, 2.0),
        ("ZZA", date(2024, 6, 1), "Fixtureland", 4.0, None, None),
    ]


def test_an_economy_s_name_may_hold_the_mark_between_code_and_name() -> None:
    rates = _rates().with_columns(pl.lit("ZZC: Fixture: Isles").alias("ref_area"))

    built = real_policy_rates(
        central_bank_policy_rates=rates, long_consumer_prices=_prices()
    ).collect()

    assert set(built["area_name"]) == {"Fixture: Isles"}


def _property_prices(*, areas: Sequence[str]) -> pl.LazyFrame:
    return _bis(
        columns={
            "ref_area": [area for area in areas for _ in range(3)],
            "value": ["real", "real", "nominal"] * len(areas),
            "unit_measure": [INDEX, YEAR_ON_YEAR, INDEX] * len(areas),
            "time_period": ["2024-Q2"] * 3 * len(areas),
            "obs_value": [112.5, -1.5, 150.0] * len(areas),
        }
    )


def _credit(*, areas: Sequence[str]) -> pl.LazyFrame:
    return _bis(
        columns={
            "borrowers_cty": [area for area in areas for _ in range(3)],
            "cg_dtype": [
                "credit_to_gdp_ratios_actual_data",
                "credit_to_gdp_gaps_actual_minus_trend",
                "credit_to_gdp_trend_hp_filter",
            ]
            * len(areas),
            "time_period": ["2024-Q2"] * 3 * len(areas),
            "obs_value": [140.0, 3.5, 136.5] * len(areas),
        }
    )


def test_property_prices_and_credit_are_set_side_by_side_each_quarter() -> None:
    built = property_and_credit(
        selected_residential_property_prices=_property_prices(areas=[FIXTURELAND]),
        credit_to_gdp_gaps=_credit(areas=[FIXTURELAND]),
    ).collect()

    # The quarter as its first day, nominal prices and the trend left out
    assert built.rows() == [
        ("ZZA", date(2024, 4, 1), "Fixtureland", False, 112.5, -1.5, 140.0, 3.5)
    ]


def test_the_bis_s_groups_of_economies_are_marked_apart() -> None:
    groups = ["4T: Emerging markets", "5R: Advanced", "XM: Euro area", "XW: World"]

    built = property_and_credit(
        selected_residential_property_prices=_property_prices(areas=groups),
        credit_to_gdp_gaps=_credit(areas=[FIXTURELAND, "XM: Euro area"]),
    ).collect()

    marked = dict(zip(built["area_code"], built["grouping"], strict=True))
    assert marked == {"ZZA": False} | dict.fromkeys(BIS_GROUPINGS, True)


def _eurostat(*, columns: Mapping[str, Sequence[object]]) -> pl.LazyFrame:
    return pl.LazyFrame(
        dict(columns),
        schema={
            name: pl.Float64 if name == "obs_value" else pl.String for name in columns
        },
    )


def test_europe_keeps_the_eu_s_members_and_its_own_figures() -> None:
    hicp = _eurostat(
        columns={
            "unit": ["RCH_A", "RCH_A", "RCH_A", "I25", "RCH_A"],
            "coicop18": ["TOTAL", "TOTAL", "TOTAL", "TOTAL", "CP01"],
            "geo": ["DE", "EA19", "US", "DE", "DE"],
            "time_period": ["2022-10"] * 5,
            "obs_value": [9.0, 10.6, 7.7, 101.2, 20.3],
        }
    )
    jobless = _eurostat(
        columns={
            "unit": ["PC_ACT", "PC_ACT", "PC_ACT", "THS_PER", "PC_ACT"],
            "s_adj": ["SA", "SA", "NSA", "SA", "SA"],
            "sex": ["T", "T", "T", "T", "F"],
            "age": ["TOTAL", "Y_LT25", "TOTAL", "TOTAL", "TOTAL"],
            "geo": ["DE"] * 5,
            "time_period": ["2022-10"] * 5,
            "obs_value": [3.0, 5.9, 2.9, 1_300.0, 2.8],
        }
    )

    built = (
        europe(hicp_monthly=hicp, unemployment_monthly=jobless).collect().sort("geo")
    )

    # Other places, units, adjustments and sexes left out
    assert built.rows() == [
        ("DE", False, date(2022, 10, 1), 9.0, 3.0, 5.9),
        ("EA19", True, date(2022, 10, 1), 10.6, None, None),
    ]

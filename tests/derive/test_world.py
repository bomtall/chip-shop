from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.derive.world import development, emissions, health
from fryer.ui.world import DEVELOPMENT, EMISSIONS, HEALTH
from tests.examples.golden import declared_table

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

# Synthetic places, but for the World Bank's World and an income group, which
# the indicators give no code of three letters
ECONOMIES = (("QM", "Synthetic Economy A", "QMA"), ("1W", "World", "WLD"))
INCOME_GROUP = ("XD", "High income", "")


def _indicator(
    *, rows: Sequence[tuple[tuple[str, str, str], int, float | None]]
) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "economy_code": [economy[0] for economy, _, _ in rows],
            "economy_name": [economy[1] for economy, _, _ in rows],
            "economy_iso3_code": [economy[2] for economy, _, _ in rows],
            "year": [year for _, year, _ in rows],
            "value": [value for _, _, value in rows],
        },
        schema={
            "economy_code": pl.String,
            "economy_name": pl.String,
            "economy_iso3_code": pl.String,
            "year": pl.Int64,
            "value": pl.Float64,
        },
    )


def _developed(**given: pl.LazyFrame) -> pl.DataFrame:
    empty = _indicator(rows=[])
    population = given.pop("population", empty).with_columns(
        pl.col("value").cast(pl.Int64)
    )
    inputs = {
        "life_expectancy": empty,
        "gdp_per_capita_ppp": empty,
        "fertility_rate": empty,
        "extreme_poverty": empty,
        "access_to_electricity": empty,
    }
    return (
        development(population=population, **(inputs | given))
        .collect()
        .sort("economy_code", "year")
    )


def test_each_economy_and_year_holds_every_indicator_s_figure() -> None:
    economy, world = ECONOMIES

    built = _developed(
        life_expectancy=_indicator(rows=[(economy, 2024, 70.5), (world, 2024, 73.3)]),
        population=_indicator(rows=[(economy, 2024, 1_000_000)]),
    )

    assert built.select("economy_code", "life_expectancy", "population").rows() == [
        ("1W", 73.3, None),
        ("QM", 70.5, 1_000_000),
    ]


def test_a_year_no_indicator_gives_a_figure_for_is_no_row() -> None:
    economy, _ = ECONOMIES

    built = _developed(
        life_expectancy=_indicator(rows=[(economy, 1960, None), (economy, 2024, 70.0)])
    )

    assert built["year"].to_list() == [2024]


def test_the_world_bank_s_aggregates_are_kept_apart_by_their_code() -> None:
    # An income group has no code of three letters, so the code of two tells
    rows = [(economy, 2024, 70.0) for economy in (*ECONOMIES, INCOME_GROUP)]

    built = _developed(life_expectancy=_indicator(rows=rows))

    assert built.select("economy_code", "economy_iso3_code", "grouping").rows() == [
        ("1W", "WLD", True),
        ("QM", "QMA", False),
        ("XD", "", True),
    ]


def test_an_economy_named_two_ways_gives_two_rows_its_key_refuses() -> None:
    economy, _ = ECONOMIES
    renamed = (economy[0], "Synthetic Economy A, renamed", economy[2])

    built = _developed(
        life_expectancy=_indicator(rows=[(economy, 2024, 70.0)]),
        fertility_rate=_indicator(rows=[(renamed, 2024, 2.1)]),
    )

    assert built["economy_name"].sort().to_list() == [
        "Synthetic Economy A",
        "Synthetic Economy A, renamed",
    ]


def _who(
    *, rows: Sequence[tuple[str, str, int, str, str | None, float | None]]
) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "location_type": [row[0] for row in rows],
            "location_code": [row[1] for row in rows],
            "year": [row[2] for row in rows],
            "dim1_code": [row[3] for row in rows],
            "dim3_code": [row[4] for row in rows],
            "value": [row[5] for row in rows],
        },
        schema={
            "location_type": pl.String,
            "location_code": pl.String,
            "year": pl.Int64,
            "dim1_code": pl.String,
            "dim3_code": pl.String,
            "value": pl.Float64,
        },
    )


def test_who_s_figures_are_set_side_by_side_by_place_year_and_sex() -> None:
    built = (
        health(
            life_expectancy=_who(
                rows=[
                    ("GLOBAL", "GLOBAL", 2023, "SEX_BTSX", None, 73.3),
                    ("COUNTRY", "QMA", 2023, "SEX_FMLE", None, None),
                ]
            ),
            healthy_life_expectancy=_who(
                rows=[("GLOBAL", "GLOBAL", 2023, "SEX_BTSX", None, 62.8)]
            ),
            under_five_mortality=_who(
                rows=[
                    ("GLOBAL", "GLOBAL", 2024, "SEX_BTSX", "WEALTHQUINTILE_TOTL", 37.4),
                    ("GLOBAL", "GLOBAL", 2024, "SEX_BTSX", "WEALTHQUINTILE_WQ1", 60.1),
                ]
            ),
        )
        .collect()
        .sort("year")
    )

    # Every household's figure, not a fifth's; a null value is no row
    assert built.rows() == [
        ("GLOBAL", "GLOBAL", 2023, "SEX_BTSX", 73.3, 62.8, None),
        ("GLOBAL", "GLOBAL", 2024, "SEX_BTSX", None, None, 37.4),
    ]


def _owid(*, rows: Sequence[tuple[str, str | None, int, float | None]]) -> pl.LazyFrame:
    measured = {
        "population": pl.Int64,
        "gdp": pl.Int64,
        "co2_per_capita": pl.Float64,
        "consumption_co2": pl.Float64,
        "share_global_co2": pl.Float64,
    }
    return pl.LazyFrame(
        {
            "country": [row[0] for row in rows],
            "year": [row[2] for row in rows],
            "iso_code": [row[1] for row in rows],
            "co2": [row[3] for row in rows],
            "cement_co2": [1.0] * len(rows),
            **{name: [None] * len(rows) for name in measured},
        },
        schema={
            "country": pl.String,
            "year": pl.Int64,
            "iso_code": pl.String,
            "co2": pl.Float64,
            "cement_co2": pl.Float64,
            **measured,
        },
    )


def test_a_place_without_a_code_is_a_grouping_but_kosovo() -> None:
    built = emissions(
        co2_and_greenhouse_gas_emissions=_owid(
            rows=[
                ("Synthetic Country", "ZZA", 2025, 5.0),
                ("World", None, 2025, 38_400.0),
                ("Kosovo", None, 2025, 7.6),
                ("International shipping", None, 2025, 700.0),
                ("Synthetic Country", "ZZA", 1750, None),
            ]
        )
    ).collect()

    # A year without any of the measures drawn is no row
    assert built.select("country", "grouping").rows() == [
        ("Synthetic Country", False),
        ("World", True),
        ("Kosovo", False),
        ("International shipping", True),
    ]


# Each build of no rows, or of one, as its declaration types its columns
BUILT: Mapping[str, Callable[[], pl.DataFrame]] = {
    DEVELOPMENT: lambda: _developed(
        life_expectancy=_indicator(rows=[(ECONOMIES[0], 2024, 70.0)])
    ),
    HEALTH: lambda: health(
        life_expectancy=_who(rows=[]),
        healthy_life_expectancy=_who(rows=[]),
        under_five_mortality=_who(rows=[]),
    ).collect(),
    EMISSIONS: lambda: emissions(
        co2_and_greenhouse_gas_emissions=_owid(rows=[])
    ).collect(),
}


@pytest.mark.parametrize("asset", list(BUILT))
def test_each_build_makes_the_columns_its_declaration_lists(asset: str) -> None:
    # Their types are judged by column_type, as the example's keys are
    assert BUILT[asset]().columns == list(declared_table(asset=asset).columns)

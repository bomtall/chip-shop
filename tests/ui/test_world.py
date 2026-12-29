import math
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.ui import world as w

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

# Synthetic economies as the development panel holds them, and the World
# Bank's World
COLUMNS = (
    "economy_code",
    "economy_name",
    "economy_iso3_code",
    "grouping",
    "year",
    "life_expectancy",
    "gdp_per_head",
    "population",
    "fertility_rate",
    "extreme_poverty",
    "electricity_access",
)
SCHEMA = {
    "economy_code": pl.String,
    "economy_name": pl.String,
    "economy_iso3_code": pl.String,
    "grouping": pl.Boolean,
    "year": pl.Int64,
    "life_expectancy": pl.Float64,
    "gdp_per_head": pl.Float64,
    "population": pl.Int64,
    "fertility_rate": pl.Float64,
    "extreme_poverty": pl.Float64,
    "electricity_access": pl.Float64,
}
DEVELOPMENT = pl.LazyFrame(
    [
        (
            "1W",
            "World",
            "WLD",
            True,
            2024,
            73.3,
            25_000.0,
            8_000_000_000,
            2.2,
            10.0,
            92.0,
        ),
        (
            "QM",
            "Synthetic A",
            "QMA",
            False,
            2024,
            60.0,
            1_000.0,
            50_000_000,
            4.5,
            40.0,
            50.0,
        ),
        (
            "QN",
            "Synthetic B",
            "QNA",
            False,
            2024,
            70.0,
            4_000.0,
            2_000_000,
            2.5,
            None,
            90.0,
        ),
        (
            "QP",
            "Synthetic C",
            "QPA",
            False,
            2024,
            80.0,
            16_000.0,
            500_000,
            1.5,
            None,
            100.0,
        ),
        (
            "QM",
            "Synthetic A",
            "QMA",
            False,
            2020,
            58.0,
            None,
            45_000_000,
            None,
            45.0,
            None,
        ),
        (
            "QN",
            "Synthetic B",
            "QNA",
            False,
            2010,
            None,
            2_000.0,
            1_500_000,
            None,
            None,
            None,
        ),
    ],
    schema=SCHEMA,
    orient="row",
)


def _health(
    *,
    rows: Sequence[tuple[str, str, int, str, float | None, float | None, float | None]],
) -> pl.LazyFrame:
    return pl.LazyFrame(
        rows,
        schema={
            "location_type": pl.String,
            "location_code": pl.String,
            "year": pl.Int64,
            "sex_code": pl.String,
            "life_expectancy": pl.Float64,
            "healthy_life_expectancy": pl.Float64,
            "under_five_mortality": pl.Float64,
        },
        orient="row",
    )


HEALTH = _health(
    rows=[
        ("GLOBAL", "GLOBAL", 2015, w.BOTH_SEXES, 72.0, 62.0, 43.0),
        ("GLOBAL", "GLOBAL", 2023, w.BOTH_SEXES, 73.3, 62.8, 38.0),
        ("GLOBAL", "GLOBAL", 2023, "SEX_FMLE", 76.1, 64.1, None),
        ("GLOBAL", "GLOBAL", 2024, w.BOTH_SEXES, None, None, 37.4),
        ("COUNTRY", "QMA", 2024, w.BOTH_SEXES, None, None, 90.0),
        ("COUNTRY", "QNA", 2024, w.BOTH_SEXES, None, None, 20.0),
        ("COUNTRY", "QZZ", 2024, w.BOTH_SEXES, None, None, 25.0),
        ("COUNTRY", "QMA", 1980, w.BOTH_SEXES, None, None, 200.0),
    ]
)
PLACES = {"World": "WLD", "Synthetic A": "QMA", "Synthetic B": "QNA"}
# The newest year of the synthetic panels
NEWEST = 2024


def test_the_world_is_picked_first_then_each_economy_by_name() -> None:
    assert w.places(development=DEVELOPMENT) == {
        "World": "WLD",
        "Synthetic A": "QMA",
        "Synthetic B": "QNA",
        "Synthetic C": "QPA",
    }


def test_a_place_the_economies_lack_is_named_by_its_code() -> None:
    assert w.name_of(places=PLACES, code="QNA") == "Synthetic B"
    assert w.name_of(places=PLACES, code="QZZ") == "QZZ"


def test_the_years_are_those_with_life_and_income_newest_first() -> None:
    assert w.years(development=DEVELOPMENT) == (2024,)


def test_the_curve_is_of_countries_with_the_one_picked_apart() -> None:
    curve = w.preston(development=DEVELOPMENT, year=2024, place="QNA")

    assert curve.select("name", "group").rows() == [
        ("Synthetic A", w.COUNTRIES),
        ("Synthetic B", "Synthetic B"),
        ("Synthetic C", w.COUNTRIES),
    ]


def test_the_curve_rises_a_set_number_of_years_each_doubling() -> None:
    # Each quadrupling of income is ten years more, so a doubling is five
    fitted = w.fit(curve=w.preston(development=DEVELOPMENT, year=2024, place=w.WORLD))

    assert fitted is not None
    assert fitted.countries == len(PLACES)
    assert math.isclose(fitted.per_doubling, 5.0)
    assert math.isclose(fitted.r_squared, 1.0)
    # Of a million people or more alone
    assert set(fitted.below) == {"Synthetic A", "Synthetic B"}


def test_fewer_than_three_countries_fit_no_curve() -> None:
    curve = w.preston(development=DEVELOPMENT, year=2024, place=w.WORLD).head(2)

    assert w.fit(curve=curve) is None


def _economies(*, years: Mapping[int, int], unaged: int) -> pl.LazyFrame:
    # Synthetic economies with GDP per head and people: of each year, as many
    # as years gives, and of the newest but one, unaged of them without a
    # life expectancy
    one = DEVELOPMENT.filter(pl.col("economy_code") == "QM", pl.col("year") == NEWEST)
    aged_from = years[NEWEST] - unaged
    return pl.concat(
        one.with_columns(
            economy_code=pl.lit(f"Q{each:02d}"),
            economy_iso3_code=pl.lit(f"Q{each:02d}"),
            year=pl.lit(year, dtype=pl.Int64),
            gdp_per_head=pl.lit(1_000.0 * (each + 1)),
            life_expectancy=pl.lit(
                None if year == NEWEST and each >= aged_from else 60.0 + each,
                dtype=pl.Float64,
            ),
        )
        for year, count in years.items()
        for each in range(count)
    )


def test_a_country_or_two_missing_from_the_newest_year_does_not_make_it_short() -> None:
    # As on the real data: two countries fewer with all three of the curve's
    # figures in its newest year, and one fewer with income's in the next
    development = _economies(
        years={NEWEST - 1: 40, NEWEST: 40, NEWEST + 1: 39}, unaged=2
    )

    income = w.spread(development=development)
    curve_rows = w.curve_rows(development=development.filter(pl.col("year") <= NEWEST))

    assert w.short_of(rows=curve_rows) is None
    assert income.short is None
    assert income.frame["year"].max() == NEWEST + 1


def test_the_curve_and_the_spread_say_short_by_one_rule() -> None:
    # Of 40 countries, 37 is short of the 95% covered and 38 is not, for
    # each section alike
    for given, short in ((38, False), (37, True)):
        development = _economies(years={NEWEST - 1: 40, NEWEST: given}, unaged=0)
        expected = w.Short(year=NEWEST, countries=given, before=40) if short else None

        assert w.short_of(rows=w.curve_rows(development=development)) == expected
        assert w.spread(development=development).short == expected


def test_a_newest_year_fewer_countries_have_than_the_year_before_is_short() -> None:
    rows = w.curve_rows(development=DEVELOPMENT)
    before = rows.with_columns(year=pl.lit(NEWEST - 1, dtype=pl.Int64))

    partial = w.short_of(rows=pl.concat([before, rows.head(2)]))

    assert partial == w.Short(year=NEWEST, countries=2, before=3)
    assert w.short_of(rows=pl.concat([before, rows])) is None
    # A year after none is as whole as it will be
    assert w.short_of(rows=rows) is None
    assert w.short_of(rows=rows.clear()) is None


def test_the_spread_of_incomes_is_of_countries_and_of_people() -> None:
    income = w.spread(development=DEVELOPMENT)
    spread = income.frame.filter(pl.col("year") == NEWEST)

    ratios = dict(zip(spread["series"], spread["ratio"], strict=True))
    # Interpolated between 1,000, 4,000 and 16,000, each counted once
    assert math.isclose(ratios["Countries"], 13_600 / 1_600)
    # Nineteen in twenty people are in the poorest country, so both tenths
    # fall in it
    assert math.isclose(ratios["People"], 1.0)
    assert income.short is None


def test_the_spread_s_ends_are_its_first_year_and_its_last_of_each_series() -> None:
    frame = pl.DataFrame(
        {
            "year": [2024, 2010, 2024, 2010],
            "series": ["People", "People", "Countries", "Countries"],
            "ratio": [4.0, 6.0, 8.0, 9.0],
        }
    )

    assert w.spread_ends(frame=frame) == (
        w.SpreadEnds(
            series="Countries", first_year=2010, first=9.0, last_year=2024, last=8.0
        ),
        w.SpreadEnds(
            series="People", first_year=2010, first=6.0, last_year=2024, last=4.0
        ),
    )


def test_a_newest_year_still_being_reported_is_left_out_of_the_spread() -> None:
    # The richest two countries have reported 2025, and the poorest not yet
    later = DEVELOPMENT.filter(
        pl.col("year") == NEWEST, pl.col("economy_code").is_in(["QN", "QP"])
    ).with_columns(year=pl.lit(NEWEST + 1, dtype=pl.Int64))

    income = w.spread(development=pl.concat([DEVELOPMENT, later]))

    assert income.short == w.Short(year=NEWEST + 1, countries=2, before=3)
    assert income.frame["year"].max() == NEWEST


def test_who_names_the_world_its_own_way() -> None:
    assert w.who_code(place=w.WORLD) == w.WHO_WORLD
    assert w.who_code(place="QMA") == "QMA"


def test_child_mortality_is_drawn_for_the_world_the_place_and_the_target() -> None:
    drawn = w.under_five_over_time(health=HEALTH, place="QMA", named="Synthetic A")

    # From 1990 alone
    assert drawn.filter(pl.col("year") == NEWEST).rows() == [
        (2024, "Synthetic A", 90.0),
        (2024, w.TARGET, 25.0),
        (2024, "World", 37.4),
    ]
    assert drawn["year"].min() == w.GOALS_BEGAN


def test_the_world_picked_is_drawn_once() -> None:
    drawn = w.under_five_over_time(health=HEALTH, place=w.WORLD, named="World")

    assert set(drawn["series"]) == {"World", w.TARGET}


@pytest.mark.parametrize("named", ["Afghanland", "Zedland"])
def test_the_world_and_the_target_keep_their_places_whichever_place_is_picked(
    named: str,
) -> None:
    # A name before the world's and one after it, each from 1990 as it is
    health = _health(
        rows=[
            ("GLOBAL", "GLOBAL", 1990, w.BOTH_SEXES, None, None, 93.0),
            ("COUNTRY", "QQA", 1990, w.BOTH_SEXES, None, None, 180.0),
        ]
    )
    rates = w.under_five_over_time(health=health, place="QQA", named=named)

    assert w.mortality_series(rates=rates, named=named) == [
        w.WORLD_NAME,
        w.TARGET,
        named,
    ]


def test_the_world_picked_keeps_the_target_in_its_place() -> None:
    rates = w.under_five_over_time(health=HEALTH, place=w.WORLD, named=w.WORLD_NAME)

    assert w.mortality_series(rates=rates, named=w.WORLD_NAME) == [
        w.WORLD_NAME,
        w.TARGET,
    ]


def test_a_place_who_does_not_rate_is_not_drawn() -> None:
    rates = w.under_five_over_time(health=HEALTH, place="QPA", named="Synthetic C")

    assert w.mortality_series(rates=rates, named="Synthetic C") == [
        w.WORLD_NAME,
        w.TARGET,
    ]


def test_the_newest_year_of_a_country_s_rate_is_counted() -> None:
    assert w.counted_under_five(health=HEALTH) == w.Counted(year=NEWEST, short=None)
    assert w.counted_under_five(health=_health(rows=[])) is None


def test_a_newest_year_still_being_reported_leaves_the_year_before_counted() -> None:
    later = _health(
        rows=[("COUNTRY", "QMA", NEWEST + 1, w.BOTH_SEXES, None, None, 85.0)]
    )

    counted = w.counted_under_five(health=pl.concat([HEALTH, later]))

    assert counted == w.Counted(
        year=NEWEST, short=w.Short(year=NEWEST + 1, countries=1, before=3)
    )


def test_the_furthest_from_the_target_come_first_by_name() -> None:
    furthest = w.furthest_from_target(health=HEALTH, places=PLACES, year=2024)

    assert furthest.rows() == [
        ("Synthetic A", 90.0),
        ("QZZ", 25.0),
        ("Synthetic B", 20.0),
    ]


def test_progress_counts_the_countries_at_the_target_and_the_fall_needed() -> None:
    progress = w.progress(health=HEALTH, year=2024)

    assert progress is not None
    assert (progress.countries, progress.met, progress.world) == (3, 2, 37.4)
    assert math.isclose(progress.fallen, 1 - (37.4 / 43) ** (1 / 9))
    assert progress.needed is not None
    assert math.isclose(progress.needed, 1 - (25 / 37.4) ** (1 / 6))


@pytest.mark.parametrize("year", [w.TARGET_YEAR, w.TARGET_YEAR + 1])
def test_no_fall_is_needed_from_the_target_s_year_on(year: int) -> None:
    # Once WHO gives the target's own year, no year is left to fall in
    reached = _health(
        rows=[
            ("GLOBAL", "GLOBAL", year, w.BOTH_SEXES, None, None, 30.0),
            ("COUNTRY", "QMA", year, w.BOTH_SEXES, None, None, 60.0),
        ]
    )

    progress = w.progress(health=pl.concat([HEALTH, reached]), year=year)

    assert progress is not None
    assert progress.needed is None
    assert math.isclose(progress.fallen, 1 - (30 / 43) ** (1 / (year - 2015)))


@pytest.mark.parametrize("year", [2015, 2022])
def test_no_progress_is_told_without_both_years_of_the_world(year: int) -> None:
    # The goals' first year has no fall since, and 2022 no world rate
    assert w.progress(health=HEALTH, year=year) is None


def test_no_progress_is_told_without_the_goals_first_year() -> None:
    later = HEALTH.filter(pl.col("year") != w.GOALS_BEGAN)

    assert w.progress(health=later, year=2024) is None


def test_years_in_ill_health_are_life_less_healthy_life_by_sex() -> None:
    ill = w.ill_health(health=HEALTH, place=w.WORLD)

    assert ill.select("year", "series").rows() == [
        (2015, "Both sexes"),
        (2023, "Both sexes"),
        (2023, "Women"),
    ]
    assert math.isclose(ill["years"][-1], 12.0)


def emissions_frame(
    *,
    rows: Sequence[tuple[str, bool, int, int | None, float | None, float | None, int]],
) -> pl.LazyFrame:
    return pl.LazyFrame(
        rows,
        schema={
            "country": pl.String,
            "grouping": pl.Boolean,
            "year": pl.Int64,
            "gdp": pl.Int64,
            "co2": pl.Float64,
            "consumption_co2": pl.Float64,
            "population": pl.Int64,
        },
        orient="row",
    )


def test_a_country_whose_gdp_grew_as_its_emissions_fell_decoupled() -> None:
    first, last = 2007, 2022
    emissions = emissions_frame(
        rows=[
            ("Falling", False, first, 100, 50.0, 60.0, 2_000_000),
            ("Falling", False, last, 150, 40.0, 70.0, 2_000_000),
            ("Rising", False, first, 100, 50.0, None, 3_000_000),
            ("Rising", False, last, 120, 60.0, None, 3_000_000),
            ("Shrinking", False, first, 100, 50.0, 50.0, 1_000_000),
            ("Shrinking", False, last, 90, 40.0, 40.0, 1_000_000),
            ("Small", False, first, 100, 50.0, 50.0, 10_000),
            ("Small", False, last, 200, 10.0, 10.0, 10_000),
            ("World", True, last, 1_000, 500.0, 500.0, 8_000_000_000),
        ]
    )

    changed, decoupled = w.decoupling(emissions=emissions)

    assert changed.select("name", "group").rows() == [
        ("Falling", w.DECOUPLED),
        ("Rising", w.BOTH_UP),
        ("Shrinking", w.OTHER),
    ]
    assert decoupled == w.Decoupled(
        first=first, last=last, countries=3, produced=1, consumed_of=2, consumed=0
    )


def test_without_gdp_nothing_is_said_of_decoupling() -> None:
    emissions = emissions_frame(rows=[("Q", False, 2022, None, 5.0, None, 2_000_000)])

    changed, decoupled = w.decoupling(emissions=emissions)

    assert (changed.is_empty(), decoupled) == (True, None)


def test_a_place_s_year_in_numbers_holds_its_newest_survey_to_the_year() -> None:
    numbers = w.in_numbers(
        development=DEVELOPMENT, place="QMA", year=2024, named="Synthetic A"
    )

    assert numbers == w.InNumbers(
        name="Synthetic A",
        year=2024,
        life_expectancy=60.0,
        gdp_per_head=1_000.0,
        fertility_rate=4.5,
        electricity_access=50.0,
        extreme_poverty=40.0,
        poverty_year=2024,
    )


def test_a_year_without_figures_has_none() -> None:
    numbers = w.in_numbers(
        development=DEVELOPMENT, place="QNA", year=2010, named="Synthetic B"
    )

    assert numbers.life_expectancy is None
    assert (numbers.extreme_poverty, numbers.poverty_year) == (None, None)

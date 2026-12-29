from datetime import date
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.derive.money import BIS_GROUPINGS
from fryer.ui import money as m

if TYPE_CHECKING:
    from collections.abc import Sequence


def _rates(
    *, rows: Sequence[tuple[str, date, str, float, float | None]]
) -> pl.LazyFrame:
    return pl.LazyFrame(
        rows,
        schema={
            "area_code": pl.String,
            "month": pl.Date,
            "area_name": pl.String,
            "policy_rate": pl.Float64,
            "inflation": pl.Float64,
        },
        orient="row",
    ).with_columns(real_rate=pl.col("policy_rate") - pl.col("inflation"))


# A synthetic United States and another economy, as the rates panel holds them
RATES = _rates(
    rows=[
        ("US", date(2018, 12, 1), "United States", 2.5, 2.0),
        ("US", date(2021, 1, 1), "United States", 0.25, 1.5),
        ("US", date(2022, 2, 1), "United States", 0.25, 8.0),
        ("US", date(2022, 3, 1), "United States", 0.5, 9.0),
        ("US", date(2022, 6, 1), "United States", 1.5, 9.1),
        ("US", date(2023, 7, 1), "United States", 5.5, 3.0),
        ("US", date(2024, 1, 1), "United States", 5.5, None),
        ("QA", date(2021, 6, 1), "Qatarland", 1.0, 0.5),
        ("QA", date(2022, 6, 1), "Qatarland", 1.0, 3.0),
    ]
)


def test_the_leading_economies_held_are_picked_first_then_by_name() -> None:
    assert m.economies(rates=RATES) == {"United States": "US", "Qatarland": "QA"}


def test_the_economy_picked_is_drawn_beside_the_leading_ones() -> None:
    held = {"United States": "US", "Qatarland": "QA"}

    assert m.shown_economies(picked="QA", held=held) == ["US", "QA"]
    assert m.shown_economies(picked="US", held=held) == ["US"]


def test_a_measure_is_drawn_from_the_first_month_as_a_share() -> None:
    drawn = m.monthly(rates=RATES, codes=["QA"], measure="real_rate")

    assert drawn.rows() == [
        (date(2021, 6, 1), "Qatarland", 0.005),
        (date(2022, 6, 1), "Qatarland", -0.02),
    ]


def test_the_policy_rate_and_inflation_are_drawn_side_by_side() -> None:
    drawn = m.rate_and_inflation(rates=RATES, code="US")

    assert drawn.filter(pl.col("month") == date(2024, 1, 1)).rows() == [
        (date(2024, 1, 1), "Policy rate", 0.055)
    ]
    assert drawn["month"].min() == date(2021, 1, 1)


def test_a_cycle_rises_from_its_last_month_at_its_low_to_its_peak() -> None:
    cycle = m.cycle(rates=RATES, code="US")

    assert cycle == m.Cycle(
        name="United States",
        low=0.25,
        first_rise=date(2022, 3, 1),
        peak=5.5,
        peak_month=date(2023, 7, 1),
        lowest_real=-8.5,
        lowest_real_month=date(2022, 3, 1),
        latest_month=date(2024, 1, 1),
        latest_real=None,
    )


def test_a_rate_that_never_rose_from_its_low_has_no_rise() -> None:
    cycle = m.cycle(rates=RATES, code="QA")

    assert cycle is not None
    assert (cycle.first_rise, cycle.peak, cycle.peak_month) == (
        None,
        1.0,
        date(2022, 6, 1),
    )


def test_an_economy_without_rates_since_the_cycle_began_has_none() -> None:
    assert m.cycle(rates=RATES, code="QZ") is None


def test_a_cycle_without_inflation_has_no_real_rate() -> None:
    rates = _rates(rows=[("QB", date(2022, 1, 1), "Q Bay", 1.0, None)])

    cycle = m.cycle(rates=rates, code="QB")

    assert cycle is not None
    assert (cycle.lowest_real, cycle.lowest_real_month) == (None, None)


def test_the_newest_month_most_economies_give_is_ranked() -> None:
    when = date(2022, 6, 1)

    assert m.newest_widest(frame=RATES, period="month", column="real_rate") == when
    assert m.ranked(
        frame=RATES, period="month", column="real_rate", when=when
    ).rows() == [("Qatarland", -2.0), ("United States", -7.6)]


def test_real_rates_are_ranked_as_shares() -> None:
    ranked = m.real_rates_ranked(rates=RATES)

    assert ranked is not None
    assert ranked.when == date(2022, 6, 1)
    assert ranked.frame.with_columns(pl.col("value").round(4)).rows() == [
        ("Qatarland", -0.02),
        ("United States", -0.076),
    ]


def test_no_month_is_ranked_of_no_values() -> None:
    empty = RATES.filter(pl.lit(value=False))

    assert m.newest_widest(frame=empty, period="month", column="real_rate") is None
    assert m.real_rates_ranked(rates=empty) is None


def _property(
    *, rows: Sequence[tuple[str, date, str, float | None, float | None]]
) -> pl.LazyFrame:
    # Each group of economies marked as the build marks it
    return pl.LazyFrame(
        rows,
        schema={
            "area_code": pl.String,
            "quarter": pl.Date,
            "area_name": pl.String,
            "real_house_prices": pl.Float64,
            "credit_gap": pl.Float64,
        },
        orient="row",
    ).with_columns(grouping=pl.col("area_code").is_in(BIS_GROUPINGS))


SECOND_QUARTER = date(2024, 4, 1)
PROPERTY = _property(
    rows=[
        ("QA", date(1970, 1, 1), "Qatarland", 50.0, None),
        ("QA", date(2007, 1, 1), "Qatarland", 150.0, 12.0),
        ("QA", SECOND_QUARTER, "Qatarland", 120.0, -3.0),
        ("XW", date(1960, 1, 1), "World", 40.0, None),
        ("QB", date(2000, 1, 1), "Q Bay", None, 1.0),
    ]
)


def test_property_cycles_are_of_economies_not_the_bis_s_groups() -> None:
    cycles = m.property_cycles(property_=PROPERTY)

    assert set(cycles.frame["series"]) == {"Qatarland"}
    assert cycles.frame.columns == ["quarter", "series", "index"]
    assert cycles.leading == ()


def test_the_leading_economies_are_drawn_before_the_longest_series() -> None:
    # Eight economies whose series start before the United States', and two
    # that start with it, whose codes come first
    earlier = [
        (f"Q{letter}", date(1960, 1, 1), f"Q {letter}", 100.0, None)
        for letter in "CDEFGHIJ"
    ]
    together = [
        (code, date(1970, 1, 1), name, 100.0, None)
        for code, name in (("AU", "Australia"), ("GB", "United Kingdom"))
    ]
    us = ("US", date(1970, 1, 1), "United States", 100.0, None)
    euro_area = ("XM", date(1950, 1, 1), "Euro area", 100.0, None)
    property_ = _property(rows=[*earlier, *together, us, euro_area])

    cycles = m.property_cycles(property_=property_)

    assert cycles.leading == ("United States", "United Kingdom")
    assert set(cycles.frame["series"]) == {
        "United States",
        "United Kingdom",
        *(name for _, _, name, _, _ in earlier[: m.CYCLES - 2]),
    }


def test_the_credit_gaps_ranked_leave_out_the_bis_s_groups() -> None:
    groups = [
        (code, SECOND_QUARTER, code, None, 20.0) for code in sorted(BIS_GROUPINGS)
    ]

    ranked = m.credit_gaps_ranked(
        property_=pl.concat([PROPERTY, _property(rows=groups)])
    )

    assert ranked is not None
    assert ranked.when == SECOND_QUARTER
    assert ranked.frame.rows() == [("Qatarland", -3.0)]


def test_no_quarter_is_ranked_without_an_economy_s_credit_gap() -> None:
    groups = PROPERTY.filter(pl.col("grouping"))

    assert m.credit_gaps_ranked(property_=groups) is None


def test_a_property_cycle_runs_from_its_peak_to_now() -> None:
    assert m.property_cycle(property_=PROPERTY, code="QA") == m.PropertyCycle(
        name="Qatarland",
        peak=150.0,
        peak_quarter=date(2007, 1, 1),
        latest=120.0,
        latest_quarter=date(2024, 4, 1),
        credit_gap=-3.0,
    )


def test_an_economy_without_real_prices_has_no_property_cycle() -> None:
    assert m.property_cycle(property_=PROPERTY, code="QB") is None


def test_a_property_cycle_without_credit_has_no_gap() -> None:
    prices = PROPERTY.filter(pl.col("area_code") == "XW")

    cycle = m.property_cycle(property_=prices, code="XW")

    assert cycle is not None
    assert cycle.credit_gap is None


def _europe(
    *, rows: Sequence[tuple[str, bool, date, float | None, float | None, float | None]]
) -> pl.LazyFrame:
    return pl.LazyFrame(
        rows,
        schema={
            "geo": pl.String,
            "grouping": pl.Boolean,
            "month": pl.Date,
            "inflation": pl.Float64,
            "unemployment": pl.Float64,
            "youth_unemployment": pl.Float64,
        },
        orient="row",
    )


OCTOBER = date(2022, 10, 1)
EUROPE = _europe(
    rows=[
        ("EE", False, OCTOBER, 22.5, 5.3, 11.6),
        ("FR", False, OCTOBER, 7.1, 7.0, None),
        ("DE", False, OCTOBER, 11.6, 3.0, 5.8),
        ("EA", True, OCTOBER, 10.6, None, None),
        ("EU27_2020", True, OCTOBER, 11.5, 6.1, 14.4),
        ("EA", True, date(2023, 10, 1), 2.9, None, None),
    ]
)


def test_the_eu_is_picked_first_then_each_member_by_name() -> None:
    assert m.members(europe=EUROPE) == {
        "European Union": "EU27_2020",
        "Estonia": "EE",
        "France": "FR",
        "Germany": "DE",
    }


def test_without_the_eu_its_members_alone_are_picked() -> None:
    members = m.members(europe=EUROPE.filter(pl.col("geo") != m.EU))

    assert list(members) == ["Estonia", "France", "Germany"]


def test_a_place_eurostat_names_no_way_is_shown_by_its_code() -> None:
    assert m.european_name(geo="EL") == "Greece"
    assert m.european_name(geo="QQ") == "QQ"


def test_dispersion_is_the_members_highest_median_and_lowest_and_the_euro_area() -> (
    None
):
    drawn = (
        m.dispersion(europe=EUROPE)
        .filter(pl.col("month") == OCTOBER)
        .with_columns(pl.col("rate").round(4))
    )

    assert drawn.rows() == [
        (OCTOBER, "Euro area", 0.106),
        (OCTOBER, m.HIGHEST, 0.225),
        (OCTOBER, m.LOWEST, 0.071),
        (OCTOBER, m.MIDDLE, 0.116),
    ]


def test_the_widest_spread_is_of_the_month_the_euro_area_peaked() -> None:
    assert m.widest(europe=EUROPE) == m.Spread(
        month=OCTOBER,
        euro_area=10.6,
        highest="Estonia",
        highest_rate=22.5,
        lowest="France",
        lowest_rate=7.1,
    )


@pytest.mark.parametrize(
    "europe",
    [
        EUROPE.filter(pl.col("geo") != m.EURO_AREA),
        EUROPE.filter(pl.col("grouping") | (pl.col("month") != OCTOBER)),
    ],
)
def test_no_spread_is_told_without_the_euro_area_or_its_members(
    europe: pl.LazyFrame,
) -> None:
    assert m.widest(europe=europe) is None


def test_a_member_s_prices_and_jobs_are_drawn_as_shares() -> None:
    drawn = m.member_lines(europe=EUROPE, geo="FR")

    assert drawn.rows() == [
        (OCTOBER, "Inflation", 0.071),
        (OCTOBER, "Unemployment", 0.07),
    ]

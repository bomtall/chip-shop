from calendar import monthrange
from dataclasses import dataclass
from datetime import date

import polars as pl
import pytest

from fryer.cli.checkout import DATASETS
from fryer.core.load import load_declaration
from fryer.ui.charts import OTHER
from fryer.ui.crime import (
    ALL_CRIMES,
    ALL_CRIMES_NAME,
    ASB,
    BY_OUTCOME,
    CHARGED,
    GROUPS,
    HALF_YEAR,
    NO_FURTHER_ACTION,
    NO_SUSPECT,
    OUTCOME_GROUPS,
    RECORDED,
    TREND,
    UNABLE,
    UNDER_INVESTIGATION,
    Commonest,
    Held,
    YearInNumbers,
    concentration,
    force_counts,
    held_by,
    monthly_by_type,
    name_of_type,
    outcomes,
    per_day,
    regional_counts,
    seasonal_factors,
    trend_lines,
    type_choices,
    year_in_numbers,
)
from fryer.ui.regions import ENGLAND_AND_WALES
from fryer.validate.validator import ValidatorName
from tests.derive.regions import LONDON, WALES

MET, SOUTH_WALES, KENT = "metropolitan_police", "south_wales_police", "kent_police"
TYPES = {
    "burglary": "Burglary",
    "robbery": "Robbery",
    "drugs": "Drugs",
    "shoplifting": "Shoplifting",
    "vehicle_crime": "Vehicle crime",
    ASB: "Anti-social behaviour",
}
FORCES = {MET: "The Met", SOUTH_WALES: "South Wales", KENT: "Kent"}
JULY = 7


@dataclass(frozen=True, kw_only=True)
class Counted:
    # A row of derived.street_crime_by_region
    month: date
    crimes: int
    region: str = LONDON
    force: str = MET
    crime_type: str = "burglary"


def by_region_of(*, rows: list[Counted]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "month": [each.month for each in rows],
            "region_code": [each.region for each in rows],
            "reported_by": [each.force for each in rows],
            "crime_type": [each.crime_type for each in rows],
            "crimes": [each.crimes for each in rows],
        },
        schema={
            "month": pl.Date,
            "region_code": pl.String,
            "reported_by": pl.String,
            "crime_type": pl.String,
            "crimes": pl.Int64,
        },
    )


def _months(*, count: int) -> list[date]:
    # From January 2014
    return [date(2014 + n // 12, n % 12 + 1, 1) for n in range(count)]


BUSY_MONTHS = _months(count=36)


def test_every_crime_is_offered_first_then_each_type_by_its_name() -> None:
    choices = type_choices(types={"robbery": "Robbery", ASB: "Anti-social behaviour"})

    assert choices == {
        ALL_CRIMES_NAME: ALL_CRIMES,
        "Anti-social behaviour": ASB,
        "Robbery": "robbery",
    }
    assert name_of_type(crime_type=ALL_CRIMES, types=TYPES) == ALL_CRIMES_NAME
    assert name_of_type(crime_type="drugs", types=TYPES) == "Drugs"


def test_the_commonest_types_are_drawn_and_the_rest_folded_into_other() -> None:
    january, february = date(2024, 1, 1), date(2024, 2, 1)
    rows = [
        Counted(month=january, crimes=50, crime_type="burglary"),
        Counted(month=january, crimes=40, crime_type="robbery"),
        Counted(month=january, crimes=30, crime_type="drugs"),
        Counted(month=january, crimes=20, crime_type="shoplifting"),
        Counted(month=january, crimes=5, crime_type="vehicle_crime"),
        # Not a crime, so never drawn among them
        Counted(month=january, crimes=900, crime_type=ASB),
        Counted(month=february, crimes=7, crime_type="vehicle_crime"),
    ]

    drawn = monthly_by_type(
        by_region=by_region_of(rows=rows), region=ENGLAND_AND_WALES, types=TYPES
    )

    assert drawn.series == ("Burglary", "Robbery", "Drugs", "Shoplifting", OTHER)
    # A month without a type counts none of it
    assert drawn.frame.filter(month=february).rows() == [
        (february, "Burglary", 0),
        (february, "Robbery", 0),
        (february, "Drugs", 0),
        (february, "Shoplifting", 0),
        (february, OTHER, 7),
    ]


def test_few_types_need_no_other() -> None:
    rows = [Counted(month=date(2024, 1, 1), crimes=3)]

    drawn = monthly_by_type(
        by_region=by_region_of(rows=rows), region=LONDON, types=TYPES
    )

    assert drawn.series == ("Burglary",)


def test_crimes_a_day_count_a_month_without_any_as_none() -> None:
    rows = [
        Counted(month=date(2024, 1, 1), crimes=31),
        Counted(month=date(2024, 3, 1), crimes=62),
        Counted(month=date(2024, 3, 1), crimes=5, region=WALES),
    ]

    days = per_day(
        by_region=by_region_of(rows=rows), region=LONDON, crime_type="burglary"
    )

    assert days.select("month", "crimes", "per_day").rows() == [
        (date(2024, 1, 1), 31, 1.0),
        (date(2024, 2, 1), 0, 0.0),
        (date(2024, 3, 1), 62, 2.0),
    ]
    assert days["trend"].null_count() == days.height


def busy_julys() -> list[Counted]:
    # Three years of a crime a day, but two a day each July
    return [
        Counted(
            month=month,
            crimes=(2 if month.month == JULY else 1)
            * monthrange(month.year, month.month)[1],
        )
        for month in BUSY_MONTHS
    ]


def test_the_trend_is_the_centred_average_of_the_twelve_months_about_each() -> None:
    # A July twice as busy as every other month: each window of the trend
    # holds one July, or two at half weight, so the trend is flat

    days = per_day(
        by_region=by_region_of(rows=busy_julys()), region=LONDON, crime_type="burglary"
    )

    trend = days.drop_nulls("trend")
    centred = BUSY_MONTHS[HALF_YEAR:-HALF_YEAR]
    assert trend["month"].to_list() == centred
    assert trend["trend"].to_list() == pytest.approx([13 / 12] * len(centred))
    lines = trend_lines(days=days)
    assert set(lines["series"]) == {RECORDED, TREND}
    assert lines.height == len(BUSY_MONTHS) + len(centred)


def test_a_season_is_each_month_against_the_trend_scaled_to_average_it() -> None:
    days = per_day(
        by_region=by_region_of(rows=busy_julys()), region=LONDON, crime_type="burglary"
    )

    factors = seasonal_factors(days=days)

    assert factors is not None
    assert factors["category"].to_list()[6] == "July"
    assert factors["above"].to_list() == pytest.approx(
        [-1 / 13] * 6 + [11 / 13] + [-1 / 13] * 5
    )
    assert factors["years"].to_list() == [2] * 12


def test_two_years_of_months_give_each_month_a_season_of_one_year() -> None:
    rows = [Counted(month=month, crimes=10) for month in _months(count=24)]
    days = per_day(
        by_region=by_region_of(rows=rows), region=LONDON, crime_type="burglary"
    )

    factors = seasonal_factors(days=days)

    assert factors is not None
    assert factors["years"].to_list() == [1] * 12


def test_a_season_needs_a_trend_about_every_month() -> None:
    months = _months(count=23)
    rows = [Counted(month=month, crimes=10) for month in months]
    days = per_day(
        by_region=by_region_of(rows=rows), region=LONDON, crime_type="burglary"
    )

    assert seasonal_factors(days=days) is None


def test_each_region_s_crimes_of_the_year_are_counted_and_named() -> None:
    rows = [
        Counted(month=date(2024, 1, 1), crimes=3),
        Counted(month=date(2024, 2, 1), crimes=4, region=WALES, force=SOUTH_WALES),
        Counted(month=date(2023, 2, 1), crimes=100),
        Counted(month=date(2024, 2, 1), crimes=100, crime_type=ASB),
    ]

    counts = regional_counts(
        by_region=by_region_of(rows=rows),
        year=2024,
        crime_type=ALL_CRIMES,
        regions={LONDON: "London"},
    )

    assert counts.rows() == [(LONDON, "London", 3), (WALES, WALES, 4)]


def test_each_force_is_counted_with_the_months_it_supplied() -> None:
    rows = [
        Counted(month=date(2024, 1, 1), crimes=3),
        Counted(month=date(2024, 2, 1), crimes=4),
        Counted(month=date(2024, 1, 1), crimes=9, force=KENT),
        # Kent supplied February, but no burglary
        Counted(month=date(2024, 2, 1), crimes=1, force=KENT, crime_type=ASB),
        Counted(month=date(2024, 2, 1), crimes=1, force=SOUTH_WALES, crime_type=ASB),
    ]

    forces = force_counts(
        by_region=by_region_of(rows=rows),
        region=ENGLAND_AND_WALES,
        year=2024,
        crime_type="burglary",
        forces=FORCES,
    )

    assert forces.months == len({row.month for row in rows})
    assert forces.frame.rows() == [
        ("Kent", 9, 2),
        ("The Met", 7, 2),
        ("South Wales", 0, 1),
    ]


def test_a_year_is_set_against_the_same_months_and_forces_before_it() -> None:
    rows = [
        # Both years hold January and February; the second, March too
        Counted(month=date(2023, 1, 1), crimes=10),
        Counted(month=date(2023, 2, 1), crimes=10),
        Counted(month=date(2024, 1, 1), crimes=12),
        Counted(month=date(2024, 2, 1), crimes=13),
        Counted(month=date(2024, 3, 1), crimes=50),
        # Kent missed February of the year before, so is left out of the change
        Counted(month=date(2023, 1, 1), crimes=40, force=KENT),
        Counted(month=date(2024, 1, 1), crimes=1, force=KENT),
        Counted(month=date(2024, 2, 1), crimes=1, force=KENT),
        Counted(month=date(2024, 1, 1), crimes=5, crime_type="robbery"),
        Counted(month=date(2024, 1, 1), crimes=30, crime_type=ASB),
    ]

    numbers = year_in_numbers(
        by_region=by_region_of(rows=rows),
        region=LONDON,
        crime_type="burglary",
        year=2024,
    )

    assert numbers == YearInNumbers(
        year=2024,
        crimes=77,
        every=82,
        asb=30,
        months=3,
        forces=2,
        commonest=Commonest(crime_type="burglary", share=77 / 82),
        change=0.25,
        months_compared=2,
        forces_compared=1,
    )


def test_a_year_after_one_of_a_single_month_is_set_against_that_month_alone() -> None:
    # As 2014 against 2013, of which only December is read
    rows = [
        Counted(month=date(2013, 12, 1), crimes=10),
        *(Counted(month=date(2014, month, 1), crimes=20) for month in range(1, 13)),
    ]

    numbers = year_in_numbers(
        by_region=by_region_of(rows=rows),
        region=LONDON,
        crime_type="burglary",
        year=2014,
    )

    assert numbers is not None
    assert (numbers.months, numbers.months_compared) == (12, 1)
    assert numbers.change == 1.0


def test_a_first_year_has_nothing_to_be_set_against() -> None:
    rows = [Counted(month=date(2024, 1, 1), crimes=12)]

    numbers = year_in_numbers(
        by_region=by_region_of(rows=rows),
        region=LONDON,
        crime_type=ALL_CRIMES,
        year=2024,
    )

    assert numbers is not None
    assert (numbers.change, numbers.months_compared, numbers.forces_compared) == (
        None,
        0,
        0,
    )


def test_a_year_of_anti_social_behaviour_alone_has_no_commonest_crime() -> None:
    rows = [Counted(month=date(2024, 1, 1), crimes=12, crime_type=ASB)]
    by_region = by_region_of(rows=rows)

    numbers = year_in_numbers(
        by_region=by_region, region=LONDON, crime_type=ASB, year=2024
    )

    assert numbers is not None
    assert (numbers.crimes, numbers.every, numbers.commonest) == (12, 0, None)
    assert (
        year_in_numbers(
            by_region=by_region, region=LONDON, crime_type=ALL_CRIMES, year=2024
        )
        is None
    )


def _by_lsoa(*, counts: dict[tuple[str, str], int]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "year": [2024] * len(counts),
            "lsoa_code": [lsoa for lsoa, _ in counts],
            "region_code": [
                WALES if lsoa.startswith("W") else LONDON for lsoa, _ in counts
            ],
            "crime_type": [crime_type for _, crime_type in counts],
            "crimes": list(counts.values()),
        }
    )


def test_concentration_is_of_every_area_with_anything_recorded() -> None:
    # Of 200 areas, burglary in two of them, one holding most of it
    areas = 200
    counts = {(f"E{n:08}", ASB): 1 for n in range(areas - 2)}
    counts |= {("E99999998", "burglary"): 90, ("E99999999", "burglary"): 10}

    held = concentration(
        by_lsoa=_by_lsoa(counts=counts), region=LONDON, year=2024, types=TYPES
    )

    assert held.lsoas == areas
    assert held_by(concentration=held, crime_type="burglary") == Held(
        half=1 / areas, top=1.0
    )
    every = held_by(concentration=held, crime_type=ALL_CRIMES)
    assert every == Held(half=1 / areas, top=1.0)
    assert held.frame["category"].to_list() == [
        ALL_CRIMES_NAME,
        "Burglary",
        "Anti-social behaviour",
    ]
    assert held_by(concentration=held, crime_type="robbery") is None


def test_the_hundredth_of_areas_holding_most_is_at_least_one() -> None:
    counts = {("E00000001", "drugs"): 3, ("E00000002", "drugs"): 1}

    held = concentration(
        by_lsoa=_by_lsoa(counts=counts),
        region=ENGLAND_AND_WALES,
        year=2024,
        types=TYPES,
    )

    assert held_by(concentration=held, crime_type="drugs") == Held(half=0.5, top=0.75)


def test_outcomes_are_grouped_and_shared_out_by_type() -> None:
    by_outcome = pl.LazyFrame(
        {
            "year": [2024] * 5,
            "region_code": [LONDON] * 4 + [WALES],
            "crime_type": ["burglary", "burglary", "burglary", "drugs", "drugs"],
            "last_outcome_category": [
                "Under investigation",
                "Investigation complete; no suspect identified",
                "Offender given a caution",
                "Awaiting court outcome",
                "Under investigation",
            ],
            "crimes": [2, 1, 1, 3, 9],
        }
    )
    burglaries = 4

    found = outcomes(
        by_outcome=by_outcome,
        region=LONDON,
        year=2024,
        crime_type="burglary",
        types=TYPES,
    )

    assert found.crimes == burglaries
    assert found.shares == {UNDER_INVESTIGATION: 0.5, NO_SUSPECT: 0.25, OTHER: 0.25}
    assert found.frame.rows() == [
        ("Burglary", UNDER_INVESTIGATION, 0.5, 2),
        ("Burglary", NO_SUSPECT, 0.25, 1),
        ("Burglary", OTHER, 0.25, 1),
        ("Drugs", CHARGED, 1.0, 3),
    ]
    none = outcomes(
        by_outcome=by_outcome, region=LONDON, year=2024, crime_type=ASB, types=TYPES
    )
    assert (none.crimes, none.shares) == (0, {})


@pytest.mark.parametrize(
    "outcome",
    [
        "Suspect charged",
        "Suspect charged as part of another case",
        "Awaiting court outcome",
        "Court result unavailable",
        "Court case unable to proceed",
        "Defendant sent to Crown Court",
        "Defendant found not guilty",
        "Offender sent to prison",
        "Offender given suspended prison sentence",
        "Offender given community sentence",
        "Offender fined",
        "Offender ordered to pay compensation",
        "Offender given conditional discharge",
        "Offender given absolute discharge",
        "Offender deprived of property",
        "Offender otherwise dealt with",
        # As the street files wrote them until March 2014
        "Offender imprisoned",
        "Offender given community penalty",
        "Offender sentenced as part of another case",
        "Suspect sent to Crown Court",
        "Suspect found not guilty",
        "Offender required to pay compensation",
    ],
)
def test_a_crime_charged_or_with_a_court_s_result_is_charged_or_at_court(
    outcome: str,
) -> None:
    assert OUTCOME_GROUPS[outcome] == CHARGED


def test_every_outcome_grouped_is_one_the_aggregate_allows() -> None:
    # So a misspelt category cannot send its crimes to Other unseen; every
    # other category allowed, as a caution or a local resolution, is Other
    table = load_declaration(path=DATASETS / f"{BY_OUTCOME}.toml").table
    assert table is not None
    [allowed] = (
        validator.params["allowed"]
        for validator in table.validators
        if validator.name == ValidatorName.ALLOWED_VALUES
    )
    assert isinstance(allowed, tuple)
    others = set(allowed) - set(OUTCOME_GROUPS)

    assert set(OUTCOME_GROUPS) < set(allowed)
    assert {*OUTCOME_GROUPS.values(), OTHER} == set(GROUPS)
    assert {
        "Offender given a caution",
        "Local resolution",
        NO_FURTHER_ACTION,
    } < others


def test_court_results_and_unknown_outcomes_are_grouped() -> None:
    by_outcome = pl.LazyFrame(
        {
            "year": [2024] * 4,
            "region_code": [LONDON] * 4,
            "crime_type": ["robbery"] * 4,
            "last_outcome_category": [
                "Offender sent to prison",
                "Defendant found not guilty",
                "Unable to prosecute suspect",
                # As a waived key may hold a category police.uk adds
                "A category added since",
            ],
            "crimes": [1, 1, 1, 1],
        }
    )

    found = outcomes(
        by_outcome=by_outcome,
        region=LONDON,
        year=2024,
        crime_type="robbery",
        types=TYPES,
    )

    assert found.shares == {CHARGED: 0.5, UNABLE: 0.25, OTHER: 0.25}
    assert found.unsplit == 0


def test_crimes_of_no_further_action_are_counted_in_other() -> None:
    # As police.uk wrote, until March 2014, what it split three ways since
    by_outcome = pl.LazyFrame(
        {
            "year": [2014] * 3,
            "region_code": [LONDON, LONDON, WALES],
            "crime_type": ["robbery", "drugs", "robbery"],
            "last_outcome_category": [NO_FURTHER_ACTION] * 3,
            "crimes": [3, 2, 9],
        }
    )
    # Of every type, in the region alone
    in_london = 3 + 2

    found = outcomes(
        by_outcome=by_outcome,
        region=LONDON,
        year=2014,
        crime_type="robbery",
        types=TYPES,
    )

    assert found.shares == {OTHER: 1.0}
    assert found.unsplit == in_london

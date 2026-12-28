from datetime import date

import polars as pl
import pytest

from fryer.derive.house_prices import BAND
from fryer.ui import house_prices as prices
from fryer.ui.charts import OTHER
from fryer.ui.house_prices import (
    ENGLAND_AND_WALES,
    STANDARD,
    Fall,
    YearInNumbers,
    held_regions,
    in_numbers,
    monthly_means,
    monthly_sales,
    name_of,
    outside_sales,
    property_series,
    region_choices,
    regional_medians,
    shown_bands,
    steepest_fall,
    yearly_medians,
    yearly_series,
)

LONDON, WALES, EAST_MIDLANDS = "E12000007", "W92000004", "E12000004"
# Where the directory places the few sales on the border it puts outside
# England and Wales
SCOTLAND = "S92000003"
ADDITIONAL = "additional_price_paid_entry"
# Synthetic sales as the aggregates count them
BY_REGION = pl.LazyFrame(
    {
        "region_code": [LONDON, LONDON, LONDON, WALES, LONDON, SCOTLAND],
        "month": [
            date(2023, 6, 1),
            date(2024, 1, 1),
            date(2024, 1, 1),
            date(2024, 1, 1),
            date(2024, 2, 1),
            date(2024, 3, 1),
        ],
        "property_type": [
            "terraced",
            "terraced",
            "flats_or_maisonettes",
            "terraced",
            "other",
            "detached",
        ],
        "old_new": ["old", "old", "new", "old", "old", "old"],
        "tenure_duration": [
            "freehold",
            "freehold",
            "leasehold",
            "freehold",
            "freehold",
            "freehold",
        ],
        "transaction_type": [STANDARD] * 4 + [ADDITIONAL, STANDARD],
        "sales": [2, 3, 1, 4, 5, 1],
        "total_price": [800_000, 1_500_000, 600_000, 800_000, 9_000_000, 300_000],
    }
)
BY_BAND = pl.LazyFrame(
    {
        "year": [2023, 2023, 2024, 2024, 2024, 2024, 2024, 2024],
        "region_code": [
            LONDON,
            LONDON,
            LONDON,
            LONDON,
            LONDON,
            WALES,
            LONDON,
            SCOTLAND,
        ],
        "transaction_type": [STANDARD] * 6 + [ADDITIONAL, STANDARD],
        "band_top": [
            400_000,
            420_000,
            248_000,
            250_000,
            600_000,
            200_000,
            900_000,
            300_000,
        ],
        "sales": [1, 1, 10, 30, 2, 4, 5, 1],
    }
)


def test_a_region_is_named_as_the_ons_names_it_or_else_by_its_code() -> None:
    assert name_of(region=LONDON) == "London"
    assert name_of(region="E12999001") == "E12999001"


def test_england_and_wales_is_chosen_first_and_the_rest_by_code() -> None:
    assert region_choices(regions=[WALES, LONDON, WALES]) == {
        "England and Wales": ENGLAND_AND_WALES,
        "London": LONDON,
        "Wales": WALES,
    }


def test_no_region_outside_england_and_wales_is_offered() -> None:
    # Land Registry registers homes in England and Wales alone, so the few
    # the directory places in Scotland are no market of their own
    assert sorted(held_regions(by_band=BY_BAND)) == [LONDON, WALES]


def test_sales_placed_outside_england_and_wales_count_in_it_alone() -> None:
    both, *regions = (
        in_numbers(by_region=BY_REGION, by_band=BY_BAND, region=region, year=2024)
        for region in (ENGLAND_AND_WALES, LONDON, WALES)
    )
    outside = outside_sales(by_band=BY_BAND, year=2024)

    assert outside == 1
    assert outside_sales(by_band=BY_BAND, year=2023) == 0
    # Every region's, and the one placed in Scotland
    assert both is not None
    assert both.sales == sum(each.sales for each in regions if each) + outside
    assert SCOTLAND not in regional_medians(by_band=BY_BAND, year=2024)["code"]


def test_monthly_sales_are_of_standard_sales_by_property_type() -> None:
    sales = monthly_sales(by_region=BY_REGION, region=LONDON)

    assert sales.rows() == [
        (date(2023, 6, 1), "Terraced", 2),
        (date(2024, 1, 1), "Flats and maisonettes", 1),
        (date(2024, 1, 1), "Terraced", 3),
    ]
    assert property_series(sales=sales) == list(prices.PROPERTY_TYPES.values())


def test_a_standard_sale_of_no_type_the_charts_name_is_drawn_as_other() -> None:
    # Land Registry types a sale other in the additional category alone, but
    # one typed so in the standard draws the page all the same
    typed = BY_REGION.with_columns(transaction_type=pl.lit(STANDARD))

    sales = monthly_sales(by_region=typed, region=LONDON)

    assert (date(2024, 2, 1), OTHER, 5) in sales.rows()
    assert property_series(sales=sales) == [*prices.PROPERTY_TYPES.values(), OTHER]


def test_england_and_wales_adds_up_every_region() -> None:
    sales = monthly_sales(by_region=BY_REGION, region=ENGLAND_AND_WALES)

    assert sales.filter(series="Terraced")["sales"].to_list() == [2, 7]


def test_monthly_means_are_of_totals_over_sales_by_age() -> None:
    means = monthly_means(by_region=BY_REGION, region=LONDON)

    assert means.rows() == [
        (date(2023, 6, 1), "Older homes", 400_000.0),
        (date(2024, 1, 1), "New builds", 600_000.0),
        (date(2024, 1, 1), "Older homes", 500_000.0),
    ]


def test_a_region_s_yearly_medians_are_shown_beside_england_and_wales() -> None:
    medians = yearly_medians(by_band=BY_BAND, region=LONDON)

    assert medians.rows() == [
        (2023, "England and Wales", 400_000),
        (2023, "London", 400_000),
        (2024, "England and Wales", 250_000),
        (2024, "London", 250_000),
    ]


def test_england_and_wales_s_medians_are_shown_once() -> None:
    medians = yearly_medians(by_band=BY_BAND, region=ENGLAND_AND_WALES)

    assert medians["series"].to_list() == ["England and Wales"] * 2


@pytest.mark.parametrize(
    ("region", "series"),
    [
        (ENGLAND_AND_WALES, ["England and Wales"]),
        (LONDON, ["England and Wales", "London"]),
        # Named before England and Wales, and drawn after it all the same
        (EAST_MIDLANDS, ["England and Wales", "East Midlands"]),
    ],
)
def test_england_and_wales_takes_the_first_colour_whichever_region_is_picked(
    region: str, series: list[str]
) -> None:
    assert yearly_series(region=region) == series


def test_a_year_in_numbers_is_of_standard_sales_with_the_additional_apart() -> None:
    numbers = in_numbers(by_region=BY_REGION, by_band=BY_BAND, region=LONDON, year=2024)

    # The newest year, which holds only the sales registered so far
    assert numbers == YearInNumbers(
        year=2024,
        sales=4,
        additional=5,
        median=250_000,
        median_before=400_000,
        mean=525_000.0,
        new_share=0.25,
        so_far=True,
    )


def test_the_first_year_has_no_median_before_it() -> None:
    numbers = in_numbers(by_region=BY_REGION, by_band=BY_BAND, region=LONDON, year=2023)

    assert numbers is not None
    assert numbers.median_before is None
    assert numbers.additional == 0
    assert not numbers.so_far


def test_a_year_without_standard_sales_in_the_region_has_no_numbers() -> None:
    # Wales has sales of 2024 alone
    numbers = in_numbers(by_region=BY_REGION, by_band=BY_BAND, region=WALES, year=2023)

    assert numbers is None


def test_bands_are_drawn_wider_with_the_tails_left_out() -> None:
    # Of 42 sales, the 2 dearest are past the last 5%
    bands = shown_bands(by_band=BY_BAND, region=LONDON, year=2024)

    assert bands.rows() == [
        (245_000, 250_000, "£245,001 to £250,000", 40, 40 / 42, 0),
    ]


def test_the_steepest_fall_is_where_the_next_band_up_keeps_fewest() -> None:
    bands = pl.DataFrame(
        {
            "band_top": [245_000, 250_000, 255_000],
            "sales": [10, 40, 4],
            "above": [40, 4, 4],
        }
    )

    assert steepest_fall(bands=bands) == Fall(
        below=40, above=4, band_top=250_000, share_kept=0.1
    )


def test_no_bands_have_no_fall() -> None:
    bands = shown_bands(by_band=BY_BAND, region=LONDON, year=1995)

    assert steepest_fall(bands=bands) is None


def test_the_wider_bands_are_each_a_whole_number_of_the_aggregate_s() -> None:
    # So each of the aggregate's bands is in one band drawn
    assert prices.SHOWN_BAND % BAND == 0


def test_every_region_s_median_of_the_year_is_given_by_code_and_name() -> None:
    medians = regional_medians(by_band=BY_BAND, year=2024)

    assert medians.rows() == [
        (LONDON, "London", 250_000),
        (WALES, "Wales", 200_000),
    ]

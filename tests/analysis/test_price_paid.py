from datetime import date

import polars as pl
import pytest

from fryer.analysis.price_paid import (
    COUNTED,
    GROUPING_TITLES,
    PRICE,
    QUANTILES,
    Grouping,
    grouping_chart,
    price_quantiles,
    quantiles_chart,
    sales_by_grouping,
    sales_by_year,
    unlisted_by_year,
    unlisted_postcodes,
)

# Synthetic sales: two in 2023, three in 2024, one of them with no postcode
SALES = pl.LazyFrame(
    {
        "date": [
            date(2023, 1, 5),
            date(2023, 1, 20),
            date(2024, 3, 1),
            date(2024, 3, 2),
            date(2024, 3, 3),
        ],
        "price": [100_000, 300_000, 200_000, 400_000, 600_000],
        "postcode": ["QA1 1AA", "QZ9 9ZZ", "QA1 1AA", None, "QZ9 9ZZ"],
        "property_type": ["flats", "detached", "flats", "flats", "terraced"],
    }
)
# The same postcode in two releases, which must not count a sale twice
POSTCODES = pl.LazyFrame({"postcode": ["QA1 1AA", "QA1 1AA", "QB1 1AB"]})


def test_each_year_counts_its_sales_and_their_median() -> None:
    assert sales_by_year(sales=SALES).to_dicts() == [
        {"year": 2023, "sales": 2, "median_price": 200_000.0},
        {"year": 2024, "sales": 3, "median_price": 400_000.0},
    ]


def test_each_year_counts_the_sales_of_each_value_of_a_grouping() -> None:
    counted = sales_by_grouping(sales=SALES, grouping=Grouping.PROPERTY_TYPE)

    assert counted.to_dicts() == [
        {"year": 2023, "series": "detached", "sales": 1},
        {"year": 2023, "series": "flats", "sales": 1},
        {"year": 2024, "series": "flats", "sales": 2},
        {"year": 2024, "series": "terraced", "sales": 1},
    ]


def test_the_commonest_value_of_a_grouping_takes_the_first_colour() -> None:
    counted = sales_by_grouping(sales=SALES, grouping=Grouping.PROPERTY_TYPE)

    spec = grouping_chart(counted=counted, grouping=Grouping.PROPERTY_TYPE).to_dict()

    assert spec["encoding"]["color"]["scale"]["domain"] == [
        "flats",
        "detached",
        "terraced",
    ]
    assert spec["encoding"]["y"]["title"] == COUNTED.title
    assert spec["title"]["subtitle"] == "By property type"


def test_every_grouping_is_titled() -> None:
    assert set(GROUPING_TITLES) == set(Grouping)


def test_each_month_has_a_line_for_each_quantile() -> None:
    quantiles = price_quantiles(sales=SALES)

    march = quantiles.filter(pl.col("month") == date(2024, 3, 1))
    assert dict(zip(march["series"], march[PRICE.column], strict=True)) == {
        "10th percentile": 240_000.0,
        "25th percentile": 300_000.0,
        "Median": 400_000.0,
        "75th percentile": 500_000.0,
        "90th percentile": 560_000.0,
    }
    assert quantiles["month"].unique().to_list() == [
        date(2023, 1, 1),
        date(2024, 3, 1),
    ]


def test_the_quantiles_are_drawn_in_their_order() -> None:
    spec = quantiles_chart(quantiles=price_quantiles(sales=SALES)).to_dict()

    assert spec["layer"][0]["encoding"]["color"]["scale"]["domain"] == list(
        QUANTILES.values()
    )


def test_a_sale_the_directory_does_not_list_or_with_no_postcode_is_unlisted() -> None:
    unlisted = unlisted_by_year(sales=SALES, postcodes=POSTCODES)

    assert unlisted.to_dicts() == [
        {"year": 2023, "sales": 2, "unlisted": 1, "share": 0.5},
        {"year": 2024, "sales": 3, "unlisted": 2, "share": pytest.approx(2 / 3)},
    ]


def test_a_year_whose_every_postcode_is_listed_has_none_unlisted() -> None:
    listed = pl.LazyFrame({"postcode": ["QA1 1AA", "QZ9 9ZZ"]})
    sales = SALES.filter(pl.col("date").dt.year() == 2023)  # noqa: PLR2004 - a year of the sales above

    assert unlisted_by_year(sales=sales, postcodes=listed).to_dicts() == [
        {"year": 2023, "sales": 2, "unlisted": 0, "share": 0.0}
    ]


def test_the_unlisted_postcodes_are_counted_most_sales_first() -> None:
    assert unlisted_postcodes(sales=SALES, postcodes=POSTCODES).to_dicts() == [
        {"postcode": "QZ9 9ZZ", "sales": 2},
        {"postcode": None, "sales": 1},
    ]

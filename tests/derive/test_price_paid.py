from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING

import polars as pl

from fryer.derive.price_paid import by_lsoa
from tests.examples.golden import declared_table

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

ENGLAND, WALES = "E01999001", "W01999001"


@dataclass(frozen=True, kw_only=True)
class Sale:
    postcode: str | None
    price: int
    sold_on: date


ONE_SALE = Sale(postcode="QA1 1AA", price=200_000, sold_on=date(2024, 1, 9))


def _sales(*, sold: Sequence[Sale]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "postcode": [sale.postcode for sale in sold],
            "price": [sale.price for sale in sold],
            "date": [sale.sold_on for sale in sold],
        },
        schema={"postcode": pl.String, "price": pl.Int64, "date": pl.Date},
    )


def _directory(*, areas: Mapping[str, str | None]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {"postcode": list(areas), "lsoa_2021_code": list(areas.values())},
        schema={"postcode": pl.String, "lsoa_2021_code": pl.String},
    )


def _by_lsoa(
    *, sold: Sequence[Sale], areas: Mapping[str, str | None]
) -> list[dict[str, object]]:
    built = by_lsoa(
        price_paid=_sales(sold=sold), postcode_directory=_directory(areas=areas)
    )
    return built.sort("lsoa_2021_code", "month").collect().to_dicts()


def test_sales_are_counted_and_totalled_per_area_and_month() -> None:
    sold = [
        Sale(postcode="QA1 1AA", price=200_000, sold_on=date(2024, 1, 9)),
        Sale(postcode="QA1 1AB", price=251_000, sold_on=date(2024, 1, 30)),
        Sale(postcode="QA1 1AA", price=300_000, sold_on=date(2024, 2, 1)),
        Sale(postcode="Q1 1AA", price=150_000, sold_on=date(2024, 1, 15)),
    ]
    areas = {"QA1 1AA": ENGLAND, "QA1 1AB": ENGLAND, "Q1 1AA": WALES}

    assert _by_lsoa(sold=sold, areas=areas) == [
        {
            "lsoa_2021_code": ENGLAND,
            "month": date(2024, 1, 1),
            "sales": 2,
            "total_price": 451_000,
            "median_price": 225_500.0,
        },
        {
            "lsoa_2021_code": ENGLAND,
            "month": date(2024, 2, 1),
            "sales": 1,
            "total_price": 300_000,
            "median_price": 300_000.0,
        },
        {
            "lsoa_2021_code": WALES,
            "month": date(2024, 1, 1),
            "sales": 1,
            "total_price": 150_000,
            "median_price": 150_000.0,
        },
    ]


def test_a_sale_placed_in_no_area_is_left_out() -> None:
    # The share left out is what rows_conserved and total_conserved bound
    sold = [
        Sale(postcode="QA1 1AA", price=200_000, sold_on=date(2024, 1, 9)),
        Sale(postcode=None, price=515_000, sold_on=date(2024, 1, 10)),
        Sale(postcode="QZ9 9ZZ", price=120_000, sold_on=date(2024, 1, 11)),
        Sale(postcode="QA9 9ZZ", price=175_000, sold_on=date(2024, 1, 12)),
    ]
    # QA9 9ZZ has no grid reference, so is in no area
    areas = {"QA1 1AA": ENGLAND, "QA9 9ZZ": None}

    [placed] = _by_lsoa(sold=sold, areas=areas)

    assert (placed["sales"], placed["total_price"]) == (1, 200_000)


def test_a_postcode_the_directory_holds_twice_places_its_sale_twice() -> None:
    # Which the build does not hide, so lookup_key_unique and rows_conserved
    # can hold the key
    directory = pl.concat([_directory(areas={"QA1 1AA": ENGLAND})] * 2)

    built = by_lsoa(
        price_paid=_sales(
            sold=[Sale(postcode="QA1 1AA", price=200_000, sold_on=date(2024, 1, 9))]
        ),
        postcode_directory=directory,
    ).collect()

    assert built["sales"].to_list() == [2]


def test_the_build_makes_the_columns_its_declaration_lists() -> None:
    table = declared_table(asset="derived.price_paid_by_lsoa")

    built = by_lsoa(
        price_paid=_sales(
            sold=[Sale(postcode="QA1 1AA", price=200_000, sold_on=date(2024, 1, 9))]
        ),
        postcode_directory=_directory(areas={"QA1 1AA": ENGLAND}),
    )

    schema = built.collect_schema()
    assert list(schema) == list(table.columns)
    assert schema == pl.Schema(
        {
            "lsoa_2021_code": pl.String,
            "month": pl.Date,
            "sales": pl.Int64,
            "total_price": pl.Int64,
            "median_price": pl.Float64,
        }
    )

from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.derive.house_prices import by_band, by_region
from tests.examples.golden import declared_table

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

ENGLAND, LONDON, WALES = "E92000001", "E12000007", "W92000004"
# As the directory codes a postcode in England in a region, one in Wales, and
# one with no grid reference
REGIONS: Mapping[str, tuple[str | None, str]] = {
    "QA1 1AA": (LONDON, ENGLAND),
    "Q1 1AA": ("W99999999", WALES),
    "QA9 9ZZ": (None, ENGLAND),
}
STANDARD = "standard_price_paid_entry"


@dataclass(frozen=True, kw_only=True)
class Sale:
    postcode: str | None
    price: int
    sold_on: date
    property_type: str = "terraced"
    old_new: str = "old"
    tenure_duration: str = "freehold"
    transaction_type: str = STANDARD


def _sales(*, sold: Sequence[Sale]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "postcode": [sale.postcode for sale in sold],
            "price": [sale.price for sale in sold],
            "date": [sale.sold_on for sale in sold],
            "property_type": [sale.property_type for sale in sold],
            "old_new": [sale.old_new for sale in sold],
            "tenure_duration": [sale.tenure_duration for sale in sold],
            "transaction_type": [sale.transaction_type for sale in sold],
        },
        schema={
            "postcode": pl.String,
            "price": pl.Int64,
            "date": pl.Date,
            "property_type": pl.String,
            "old_new": pl.String,
            "tenure_duration": pl.String,
            "transaction_type": pl.String,
        },
    )


def _directory(*, regions: Mapping[str, tuple[str | None, str]]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "postcode": list(regions),
            "region_code": [region for region, _ in regions.values()],
            "country_code": [country for _, country in regions.values()],
        },
        schema={
            "postcode": pl.String,
            "region_code": pl.String,
            "country_code": pl.String,
        },
    )


type Build = Callable[..., pl.LazyFrame]


def _built(*, build: Build, sold: Sequence[Sale]) -> list[dict[str, object]]:
    frame = build(
        price_paid=_sales(sold=sold), postcode_directory=_directory(regions=REGIONS)
    )
    return frame.collect().sort(pl.all()).to_dicts()


def test_sales_are_counted_and_totalled_per_region_month_and_kind() -> None:
    sold = [
        Sale(postcode="QA1 1AA", price=200_000, sold_on=date(2024, 1, 9)),
        Sale(postcode="QA1 1AA", price=251_000, sold_on=date(2024, 1, 30)),
        Sale(postcode="QA1 1AA", price=300_000, sold_on=date(2024, 2, 1)),
        Sale(
            postcode="QA1 1AA",
            price=410_000,
            sold_on=date(2024, 2, 3),
            property_type="flats_or_maisonettes",
            old_new="new",
            tenure_duration="leasehold",
        ),
    ]

    built = _built(build=by_region, sold=sold)

    assert [(row["month"], row["sales"], row["total_price"]) for row in built] == [
        (date(2024, 1, 1), 2, 451_000),
        (date(2024, 2, 1), 1, 410_000),
        (date(2024, 2, 1), 1, 300_000),
    ]
    assert built[1] | {"month": None} == {
        "region_code": LONDON,
        "month": None,
        "property_type": "flats_or_maisonettes",
        "old_new": "new",
        "tenure_duration": "leasehold",
        "transaction_type": STANDARD,
        "sales": 1,
        "total_price": 410_000,
    }


def test_a_sale_in_wales_is_placed_in_its_country() -> None:
    # The directory gives Wales a pseudo region, which names no area
    sold = [Sale(postcode="Q1 1AA", price=150_000, sold_on=date(2024, 1, 15))]

    [placed] = _built(build=by_region, sold=sold)

    assert placed["region_code"] == WALES


@pytest.mark.parametrize("build", [by_region, by_band])
def test_a_sale_placed_in_no_region_is_left_out(build: Build) -> None:
    # The share left out is what rows_conserved bounds
    sold = [
        Sale(postcode="QA1 1AA", price=200_000, sold_on=date(2024, 1, 9)),
        Sale(postcode=None, price=515_000, sold_on=date(2024, 1, 10)),
        Sale(postcode="QZ9 9ZZ", price=120_000, sold_on=date(2024, 1, 11)),
        Sale(postcode="QA9 9ZZ", price=175_000, sold_on=date(2024, 1, 12)),
    ]

    [placed] = _built(build=build, sold=sold)

    assert (placed["region_code"], placed["sales"]) == (LONDON, 1)


@pytest.mark.parametrize("build", [by_region, by_band])
def test_a_postcode_the_directory_holds_twice_places_its_sale_twice(
    build: Build,
) -> None:
    # Which the build does not hide, so lookup_key_unique and rows_conserved
    # can hold the key
    directory = pl.concat([_directory(regions={"QA1 1AA": (LONDON, ENGLAND)})] * 2)

    built = build(
        price_paid=_sales(
            sold=[Sale(postcode="QA1 1AA", price=200_000, sold_on=date(2024, 1, 9))]
        ),
        postcode_directory=directory,
    ).collect()

    assert built["sales"].to_list() == [2]


def test_a_band_holds_prices_up_to_and_including_its_top() -> None:
    # So the sales at a stamp duty threshold exactly are counted below it
    prices = [249_001, 250_000, 250_000, 250_001, 0]
    sold = [
        Sale(postcode="QA1 1AA", price=price, sold_on=date(2024, 1, 9))
        for price in prices
    ]

    built = _built(build=by_band, sold=sold)

    assert [(row["band_top"], row["sales"]) for row in built] == [
        (0, 1),
        (250_000, 3),
        (251_000, 1),
    ]


def test_bands_are_counted_per_region_and_category() -> None:
    sold = [
        Sale(postcode="QA1 1AA", price=200_000, sold_on=date(2024, 1, 9)),
        Sale(
            postcode="QA1 1AA",
            price=199_500,
            sold_on=date(2024, 5, 9),
            transaction_type="additional_price_paid_entry",
        ),
        Sale(postcode="Q1 1AA", price=199_999, sold_on=date(2024, 3, 9)),
    ]

    built = _built(build=by_band, sold=sold)

    assert built == [
        {
            "year": 2024,
            "region_code": LONDON,
            "transaction_type": "additional_price_paid_entry",
            "band_top": 200_000,
            "sales": 1,
        },
        {
            "year": 2024,
            "region_code": LONDON,
            "transaction_type": STANDARD,
            "band_top": 200_000,
            "sales": 1,
        },
        {
            "year": 2024,
            "region_code": WALES,
            "transaction_type": STANDARD,
            "band_top": 200_000,
            "sales": 1,
        },
    ]


@pytest.mark.parametrize(
    ("asset", "build"),
    [
        ("derived.price_paid_by_region", by_region),
        ("derived.price_paid_by_band", by_band),
    ],
)
def test_the_build_makes_the_columns_its_declaration_lists(
    asset: str, build: Build
) -> None:
    table = declared_table(asset=asset)

    built = build(
        price_paid=_sales(
            sold=[Sale(postcode="QA1 1AA", price=200_000, sold_on=date(2024, 1, 9))]
        ),
        postcode_directory=_directory(regions=REGIONS),
    )

    # Their types are judged by column_type, as the example's keys are
    assert list(built.collect_schema()) == list(table.columns)

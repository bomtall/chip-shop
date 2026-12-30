from enum import StrEnum
from typing import TYPE_CHECKING

import polars as pl

from fryer.ui.charts import (
    Measure,
    Titled,
    Unit,
    monthly_lines,
    yearly_lines,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

    import altair as alt

# What the price paid notebook reads, written again from the old Jupyter one:
# every sale, and every release of the postcode directory, for the postcodes
# it lists
SALES = "land_registry.price_paid"
POSTCODES = "ons.postcode_directory"
COUNTED = Measure(column="sales", title="Sales", unit=Unit.COUNT)
PRICE = Measure(column="price", title="Price paid", unit=Unit.POUNDS)
# The share of prices below each, named as the lines are
QUANTILES = {
    0.1: "10th percentile",
    0.25: "25th percentile",
    0.5: "Median",
    0.75: "75th percentile",
    0.9: "90th percentile",
}


class Grouping(StrEnum):
    # The columns a year's sales are counted by, each with no more values than
    # a chart has colours
    PROPERTY_TYPE = "property_type"
    OLD_NEW = "old_new"
    TENURE_DURATION = "tenure_duration"
    TRANSACTION_TYPE = "transaction_type"
    RECORD_STATUS = "record_status_monthly_file_only"


# How a chart names each grouping
GROUPING_TITLES: Mapping[Grouping, str] = {
    Grouping.PROPERTY_TYPE: "Property type",
    Grouping.OLD_NEW: "Newly built or not",
    Grouping.TENURE_DURATION: "Tenure",
    Grouping.TRANSACTION_TYPE: "Price paid category",
    Grouping.RECORD_STATUS: "Record status",
}


def sales_by_year(*, sales: pl.LazyFrame) -> pl.DataFrame:
    return (
        sales.group_by(year=pl.col("date").dt.year())
        .agg(sales=pl.len(), median_price=pl.col("price").median())
        .sort("year")
        .collect()
    )


def sales_by_grouping(*, sales: pl.LazyFrame, grouping: Grouping) -> pl.DataFrame:
    # Each year's sales of each value, as a series of the chart
    return (
        sales.group_by(year=pl.col("date").dt.year(), series=pl.col(grouping))
        .agg(sales=pl.len())
        .sort("year", "series")
        .collect()
    )


def grouping_chart(*, counted: pl.DataFrame, grouping: Grouping) -> alt.TopLevelMixin:
    # The commonest value first, so it keeps the first colour
    totals = counted.group_by("series").agg(pl.col("sales").sum())
    series = totals.sort("sales", "series", descending=[True, False])["series"]
    return yearly_lines(
        frame=counted,
        series=series.to_list(),
        measure=COUNTED,
        titled=Titled(
            title="Sales each year", subtitle=f"By {GROUPING_TITLES[grouping].lower()}"
        ),
    )


def price_quantiles(*, sales: pl.LazyFrame) -> pl.DataFrame:
    # Of whichever homes sold that month, which are not the same homes from
    # one month to the next, so a rise is not by itself a rise in prices
    wide = (
        sales.group_by(month=pl.col("date").dt.month_start())
        .agg(
            # Between the two sales either side, as a median of an even
            # number of sales is
            pl.col("price").quantile(share, interpolation="linear").alias(name)
            for share, name in QUANTILES.items()
        )
        .collect()
    )
    return wide.unpivot(
        index="month", variable_name="series", value_name=PRICE.column
    ).sort("month", "series")


def quantiles_chart(*, quantiles: pl.DataFrame) -> alt.TopLevelMixin:
    return monthly_lines(
        frame=quantiles,
        series=list(QUANTILES.values()),
        measure=PRICE,
        titled=Titled(
            title="Prices paid each month",
            subtitle="Of the homes that sold, which differ from month to month",
        ),
    )


def unlisted_by_year(*, sales: pl.LazyFrame, postcodes: pl.LazyFrame) -> pl.DataFrame:
    # A sale whose postcode no release of the directory lists, or that has
    # none, cannot be placed on a map or in an area
    unlisted = _unlisted(sales=sales, postcodes=postcodes)
    return (
        sales.group_by(year=pl.col("date").dt.year())
        .agg(sales=pl.len())
        .join(
            unlisted.group_by(year=pl.col("date").dt.year()).agg(unlisted=pl.len()),
            on="year",
            how="left",
        )
        .with_columns(pl.col("unlisted").fill_null(0))
        .with_columns(share=pl.col("unlisted") / pl.col("sales"))
        .sort("year")
        .collect()
    )


def unlisted_postcodes(*, sales: pl.LazyFrame, postcodes: pl.LazyFrame) -> pl.DataFrame:
    # Most sales first, so a postcode the directory has lost stands out
    return (
        _unlisted(sales=sales, postcodes=postcodes)
        .group_by("postcode")
        .agg(sales=pl.len())
        .sort("sales", "postcode", descending=[True, False], nulls_last=True)
        .collect()
    )


def _unlisted(*, sales: pl.LazyFrame, postcodes: pl.LazyFrame) -> pl.LazyFrame:
    # An anti join, so a postcode in several releases does not multiply a
    # sale, and one with no postcode, which matches nothing, is kept
    listed = postcodes.select("postcode").unique()
    return sales.join(listed, on="postcode", how="anti")

from typing import TYPE_CHECKING

import polars as pl

from fryer.ui.charts import Measure, Titled, Unit, yearly_lines

if TYPE_CHECKING:
    import altair as alt

# What the road collisions notebook reads, written again from the old
# exploratory Jupyter one and the counts its choropleth drew
COLLISIONS = "dft.road_collisions"
SEVERITIES = ("fatal", "serious", "slight")
UNLOCATED = Measure(column="unlocated", title="Collisions", unit=Unit.COUNT)
# A collision with neither a grid position nor an ONS district cannot be
# placed on a map or in an area; the old district code is no help, as it is
# no longer recorded from the 2024 data on
_UNPLACED = (
    pl.col("latitude").is_null()
    & pl.col("longitude").is_null()
    & pl.col("local_authority_ons_district").is_null()
)


def unlocated_by_year(*, collisions: pl.LazyFrame) -> pl.DataFrame:
    # Each year's collisions of each severity, and how many are unplaced
    return (
        collisions.group_by(year="collision_year", series="collision_severity")
        .agg(collisions=pl.len(), unlocated=_UNPLACED.sum())
        .with_columns(share=pl.col("unlocated") / pl.col("collisions"))
        .sort("year", "series")
        .collect()
    )


def unlocated_chart(*, unlocated: pl.DataFrame) -> alt.TopLevelMixin:
    return yearly_lines(
        frame=unlocated,
        series=list(SEVERITIES),
        measure=UNLOCATED,
        titled=Titled(
            title="Collisions with no location",
            subtitle="Neither a grid position nor an ONS district, by severity",
        ),
    )


def by_district(*, collisions: pl.LazyFrame) -> pl.DataFrame:
    # What the old choropleth shaded each district by, as a table: no
    # declared asset outlines the districts. Most collisions first
    return (
        collisions.filter(pl.col("local_authority_ons_district").is_not_null())
        .group_by(district="local_authority_ons_district")
        .agg(
            collisions=pl.len(),
            casualties=pl.col("number_of_casualties").sum(),
            vehicles=pl.col("number_of_vehicles").sum(),
        )
        .sort("collisions", "district", descending=[True, False])
        .collect()
    )

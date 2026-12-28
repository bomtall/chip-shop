from dataclasses import dataclass
from typing import TYPE_CHECKING

import polars as pl

from fryer.ui.written import pounds
from fryer.validate.published import lower_medians

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

# What the house prices dashboard works out from the price paid aggregates,
# each figure from the rows readers see, never typed in. Every figure is of
# standard sales alone, as the ONS's and the UK House Price Index's are: the
# additional category holds repossessions, buy-to-lets bought with a mortgage
# and sales to companies, often of many homes at one price
BY_REGION = "derived.price_paid_by_region"
BY_BAND = "derived.price_paid_by_band"
STANDARD = "standard_price_paid_entry"
# England and Wales together, by the code the ONS gives the two
ENGLAND_AND_WALES = "K04000001"
# As the ONS names its regions, and Scotland for the few sales on the border
REGION_NAMES: Mapping[str, str] = {
    ENGLAND_AND_WALES: "England and Wales",
    "E12000001": "North East",
    "E12000002": "North West",
    "E12000003": "Yorkshire and The Humber",
    "E12000004": "East Midlands",
    "E12000005": "West Midlands",
    "E12000006": "East of England",
    "E12000007": "London",
    "E12000008": "South East",
    "E12000009": "South West",
    "W92000004": "Wales",
    "S92000003": "Scotland",
}
# The property types of standard sales, as the charts name them; other is
# only ever an additional sale, so a standard one of it fails the page loudly
PROPERTY_TYPES: Mapping[str, str] = {
    "detached": "Detached",
    "semi_detached": "Semi-detached",
    "terraced": "Terraced",
    "flats_or_maisonettes": "Flats and maisonettes",
}
AGES: Mapping[str, str] = {"new": "New builds", "old": "Older homes"}
# The width of the bands the stamp duty chart draws: five of the aggregate's,
# so the many prices at round thousands do not hide the steps at a threshold
SHOWN_BAND = 5_000
# The share of a year's sales either side of the bands drawn, as the few
# dearest sales would stretch the chart far past the rest
TAIL = 0.05


@dataclass(frozen=True, kw_only=True)
class YearInNumbers:
    year: int
    sales: int
    # Sales of the additional category, left out of every other figure
    additional: int
    # The top of the band holding the middle sale, and that of the year before
    median: int
    median_before: int | None
    mean: float
    new_share: float


@dataclass(frozen=True, kw_only=True)
class Fall:
    # The steepest fall in sales from one band to the next above it
    below: int
    above: int
    band_top: int
    share_kept: float


def name_of(*, region: str) -> str:
    # A region the names lack, as a synthetic example's, is shown by its code
    return REGION_NAMES.get(region, region)


def region_choices(*, regions: Iterable[str]) -> dict[str, str]:
    # By name, England and Wales first and the rest in the order of their codes
    codes = [ENGLAND_AND_WALES, *sorted(set(regions) - {ENGLAND_AND_WALES})]
    return {name_of(region=code): code for code in codes}


def in_region(*, frame: pl.LazyFrame, region: str) -> pl.LazyFrame:
    standard = frame.filter(pl.col("transaction_type") == STANDARD)
    if region == ENGLAND_AND_WALES:
        return standard
    return standard.filter(pl.col("region_code") == region)


def monthly_sales(*, by_region: pl.LazyFrame, region: str) -> pl.DataFrame:
    return (
        in_region(frame=by_region, region=region)
        .group_by("month", "property_type")
        .agg(pl.col("sales").sum())
        .with_columns(series=pl.col("property_type").replace_strict(PROPERTY_TYPES))
        .select("month", "series", "sales")
        .sort("month", "series")
        .collect()
    )


def monthly_means(*, by_region: pl.LazyFrame, region: str) -> pl.DataFrame:
    # A mean, as totals add up across the aggregate's groups, where medians
    # would not
    return (
        in_region(frame=by_region, region=region)
        .group_by("month", "old_new")
        .agg(mean=pl.col("total_price").sum() / pl.col("sales").sum())
        .with_columns(series=pl.col("old_new").replace_strict(AGES))
        .select("month", "series", "mean")
        .sort("month", "series")
        .collect()
    )


def yearly_medians(*, by_band: pl.LazyFrame, region: str) -> pl.DataFrame:
    # The region's, beside England and Wales's
    shown = [region] if region == ENGLAND_AND_WALES else [region, ENGLAND_AND_WALES]
    return pl.concat(
        [
            lower_medians(
                rows=in_region(frame=by_band, region=each),
                value="band_top",
                weight="sales",
                by=("year",),
            )
            .select("year", series=pl.lit(name_of(region=each)), median="band_top")
            .collect()
            for each in shown
        ]
    ).sort("year", "series")


def regional_medians(*, by_band: pl.LazyFrame, year: int) -> pl.DataFrame:
    # Every region's median of the year, by its code, as a map shades them,
    # and named, a region the names lack by its code, as name_of names it
    return (
        lower_medians(
            rows=in_region(frame=by_band, region=ENGLAND_AND_WALES).filter(
                pl.col("year") == year
            ),
            value="band_top",
            weight="sales",
            by=("region_code",),
        )
        .select(
            code="region_code",
            region=pl.col("region_code").replace(REGION_NAMES),
            median="band_top",
        )
        .sort("code")
        .collect()
    )


def summary_year(*, years: Iterable[int], published_in: int) -> int:
    # The newest year that was over when the snapshot was published, as a
    # year still going holds only the sales registered so far; the newest if
    # none was
    every = sorted(years)
    over = [year for year in every if year < published_in]
    return (over or every)[-1]


def year_options(*, years: Iterable[int], published_in: int) -> tuple[str, ...]:
    # The year summed up first, then the years before it, newest first
    summed = summary_year(years=years, published_in=published_in)
    rest = sorted((year for year in years if year != summed), reverse=True)
    return tuple(str(year) for year in (summed, *rest))


def in_numbers(
    *, by_region: pl.LazyFrame, by_band: pl.LazyFrame, region: str, year: int
) -> YearInNumbers | None:
    # None for a year without standard sales in the region, as Scotland has
    # but the few on the border, in some years alone
    medians = yearly_medians(by_band=by_band, region=region).filter(
        pl.col("series") == name_of(region=region)
    )
    median = dict(zip(medians["year"], medians["median"], strict=True))
    of_year = in_region(frame=by_region, region=region).filter(
        pl.col("month").dt.year() == year
    )
    sales, total, new = (
        of_year.select(
            pl.col("sales").sum(),
            pl.col("total_price").sum(),
            pl.col("sales").filter(pl.col("old_new") == "new").sum().alias("new"),
        )
        .collect()
        .row(0)
    )
    if not sales:
        return None
    additional = by_region.filter(
        pl.col("month").dt.year() == year,
        pl.col("transaction_type") != STANDARD,
        pl.lit(region == ENGLAND_AND_WALES) | (pl.col("region_code") == region),
    ).select(pl.col("sales").sum())
    return YearInNumbers(
        year=year,
        sales=sales,
        additional=additional.collect().item(),
        median=median[year],
        median_before=median.get(year - 1),
        mean=total / sales,
        new_share=new / sales,
    )


def shown_bands(*, by_band: pl.LazyFrame, region: str, year: int) -> pl.DataFrame:
    # The year's sales in the wider bands drawn, each as a share of them all
    # and with the sales of the band next above it, leaving out the cheapest
    # and the dearest bands, in its tails
    top = (pl.col("band_top") + SHOWN_BAND - 1) // SHOWN_BAND * SHOWN_BAND
    bands = (
        in_region(frame=by_band, region=region)
        .filter(pl.col("year") == year)
        .group_by(band_top=top)
        .agg(pl.col("sales").sum())
        .collect()
    )
    above = bands.select(
        band_top=pl.col("band_top") - SHOWN_BAND, above=pl.col("sales")
    )
    shown = (
        bands.join(above, on="band_top", how="left")
        .sort("band_top")
        .with_columns(
            pl.col("above").fill_null(0),
            share=pl.col("sales") / pl.col("sales").sum(),
        )
        .filter(
            pl.col("share").cum_sum() >= TAIL,
            pl.col("share").cum_sum() - pl.col("share") <= 1 - TAIL,
        )
    )
    return shown.select(
        band_bottom=pl.col("band_top") - SHOWN_BAND,
        band_top="band_top",
        band=pl.Series(
            [
                f"{pounds(value=top - SHOWN_BAND + 1)} to {pounds(value=top)}"
                for top in shown["band_top"]
            ],
            dtype=pl.String,
        ),
        sales="sales",
        share="share",
        above="above",
    )


def steepest_fall(*, bands: pl.DataFrame) -> Fall | None:
    # The band whose next band up holds the fewest sales for its own, as a
    # stamp duty threshold leaves few sales just above it; None of no bands
    if bands.is_empty():
        return None
    steepest = (
        bands.with_columns(kept=pl.col("above") / pl.col("sales"))
        .sort("kept", "band_top")
        .row(0, named=True)
    )
    return Fall(
        below=steepest["sales"],
        above=steepest["above"],
        band_top=steepest["band_top"],
        share_kept=steepest["kept"],
    )

from dataclasses import dataclass
from typing import TYPE_CHECKING

import marimo as mo
import polars as pl

from fryer.core.load import load_declaration
from fryer.derive.house_prices import BAND
from fryer.run.status import freshness
from fryer.store.exported import exported
from fryer.ui import house_prices as prices
from fryer.ui.areas import OUTLINES, REGIONS, Area, areas_of
from fryer.ui.charts import (
    Measure,
    Titled,
    Unit,
    area_map,
    band_bars,
    monthly_lines,
    yearly_lines,
)
from fryer.ui.dashboard import (
    Params,
    checked_section,
    licence_text,
    picker,
    table_view,
    version_text,
)
from fryer.ui.html import shown
from fryer.ui.published import Compared, compared
from fryer.ui.snapshot import Published, Snapshot, newest_snapshot, published
from fryer.ui.written import percent, pounds, whole

if TYPE_CHECKING:
    from collections.abc import Iterable
    from pathlib import Path

    from fryer.core.declaration import Declaration
    from fryer.run.output import AssetFreshness

TITLE = "# House prices in England and Wales"
# The address's query names the view, so it can be bookmarked or sent
REGION, YEAR = "region", "year"


@dataclass(frozen=True, kw_only=True)
class HousePrices:
    # What the dashboard reads, once a session: the two aggregates as readers
    # see them, never the sales they count, and the figures they are checked
    # against; and the regions and years they hold, to be picked from
    snapshot: Snapshot
    by_region: Published
    by_band: Published
    declarations: tuple[Declaration, ...]
    freshness: tuple[AssetFreshness, ...]
    compared: tuple[Compared, ...]
    regions: dict[str, str]
    years: tuple[str, ...]
    # England's regions outlined, read as the aggregates are; None where the
    # snapshot holds no outlines, and the map is left out
    outlines: Published | None
    areas: tuple[Area, ...] | None


def house_prices(*, root: Path, datasets: Path) -> HousePrices | None:
    # root is an access class's tree, read through its ledger export and its
    # objects; None until both aggregates are published
    found = exported(root=root)
    snapshot = newest_snapshot(exported=found)
    if snapshot is None:
        return None
    by_region, by_band = (
        published(root=root, exported=found, snapshot=snapshot, asset=asset)
        for asset in (prices.BY_REGION, prices.BY_BAND)
    )
    if by_region is None or by_band is None:
        return None
    outlines = published(root=root, exported=found, snapshot=snapshot, asset=REGIONS)
    declarations = {
        asset: load_declaration(path=datasets / f"{asset}.toml")
        for asset in (prices.BY_REGION, prices.BY_BAND)
    }
    shown = (
        dict(declarations)
        if outlines is None
        else declarations
        | {REGIONS: load_declaration(path=datasets / f"{REGIONS}.toml")}
    )
    years = by_band.frame.select(pl.col("year").unique()).collect()["year"]
    return HousePrices(
        snapshot=snapshot,
        by_region=by_region,
        by_band=by_band,
        declarations=tuple(shown.values()),
        freshness=freshness(exported=found),
        compared=compared(exported=found, snapshot=snapshot, declarations=declarations),
        regions=prices.region_choices(
            regions=prices.held_regions(by_band=by_band.frame)
        ),
        years=_years(years=years),
        outlines=outlines,
        areas=None
        if outlines is None
        else areas_of(root=root, boundaries=outlines, key=OUTLINES),
    )


def _years(*, years: Iterable[int]) -> tuple[str, ...]:
    # Newest first, so the page opens on the newest year, which its text
    # says holds only the sales registered so far
    return tuple(str(year) for year in sorted(years, reverse=True))


def region_picker(
    *, house: HousePrices | None, params: Params
) -> mo.ui.dropdown | None:
    # A picker of its own, as marimo runs again what reads an element only
    # where a cell names it
    if house is None:
        return None
    return picker(label="Region", options=house.regions, params=params, name=REGION)


def year_picker(*, house: HousePrices | None, params: Params) -> mo.ui.dropdown | None:
    if house is None:
        return None
    options = {year: year for year in house.years}
    return picker(label="Year", options=options, params=params, name=YEAR)


def house_prices_page(
    *,
    house: HousePrices | None,
    region: mo.ui.dropdown | None,
    year: mo.ui.dropdown | None,
) -> mo.Html:
    if house is None or region is None or year is None:
        return mo.md(
            f"{TITLE}\n\nNo house prices are published yet: they need"
            f" {prices.BY_REGION} and {prices.BY_BAND}."
        )
    return mo.vstack(
        [
            mo.md(TITLE),
            mo.hstack([region, year], justify="start"),
            *_shown(house=house, region=region.value, year=int(year.value)),
        ]
    )


def _shown(*, house: HousePrices, region: str, year: int) -> list[object]:
    named = prices.name_of(region=region)
    # The years are newest first
    newest = int(house.years[0])
    return [
        mo.md(
            version_text(
                snapshot=house.snapshot,
                freshness=house.freshness,
                published=tuple(
                    each
                    for each in (house.by_region, house.by_band, house.outlines)
                    if each is not None
                ),
            )
        ),
        mo.md(
            year_text(
                numbers=prices.in_numbers(
                    by_region=house.by_region.frame,
                    by_band=house.by_band.frame,
                    region=region,
                    year=year,
                ),
                named=named,
                year=year,
                newest=newest,
            )
        ),
        *_across_regions(house=house, year=year, newest=newest),
        *_over_time(house=house, region=region, named=named, newest=newest),
        *_in_bands(house=house, region=region, named=named, year=year, newest=newest),
        mo.md(checked_section(compared=house.compared)),
        mo.md(
            "## Licence and attribution\n\n"
            + licence_text(declarations=house.declarations)
        ),
    ]


def registered_so_far(*, newest: int) -> str:
    # What the newest year lacks, said wherever the page draws it: Land
    # Registry registers a sale weeks or months after it, past the turn of
    # the year too
    return (
        f"{newest} holds only the sales registered so far, and {newest - 1} may"
        " still gain some"
    )


def _if_newest(*, year: int, newest: int) -> str:
    # After a chart's subtitle of one year
    return f"; {registered_so_far(newest=newest)}" if year == newest else ""


def year_text(
    *, numbers: prices.YearInNumbers | None, named: str, year: int, newest: int
) -> str:
    heading = f"## {shown(text=named)} in {year}\n\n"
    if numbers is None:
        return f"{heading}No standard sale of {year} is published here."
    sales = whole(value=numbers.sales)
    so_far = year == newest
    registered = (
        f"{sales} standard sales have been registered:"
        f" {registered_so_far(newest=newest)}."
        if so_far
        else f"{sales} standard sales were registered."
    )
    against = _against(numbers=numbers, so_far=so_far)
    return (
        heading + f"{registered} The middle one was in the price band up to"
        f" {pounds(value=numbers.median)}, {against}. Their mean price was"
        f" {pounds(value=numbers.mean)}, and {percent(value=numbers.new_share)}"
        f" of them were new builds. {whole(value=numbers.additional)} more were"
        " additional sales, as repossessions and sales to companies are, which"
        " no figure here counts."
    )


def _against(*, numbers: prices.YearInNumbers, so_far: bool) -> str:
    before, year = numbers.median_before, numbers.year
    if before is None:
        return f"in the first year of sales here, {year}"
    # The newest year's change is of the sales registered so far, which the
    # sentence before says whole
    said = " so far" if so_far else ""
    if before == numbers.median:
        return f"as in {year - 1}{said}"
    rise = numbers.median / before - 1
    moved = "above" if rise > 0 else "below"
    return f"{percent(value=abs(rise))} {moved} {year - 1}'s{said}"


def _across_regions(*, house: HousePrices, year: int, newest: int) -> list[object]:
    medians = prices.regional_medians(by_band=house.by_band.frame, year=year)
    outside = prices.outside_sales(by_band=house.by_band.frame, year=year)
    tabled = [
        table_view(
            frame=medians.select("region", "median"),
            title=f"Median price by region in {year}",
            units={"median": Unit.POUNDS},
        ),
        *([mo.md(outside_text(sales=outside))] if outside else []),
    ]
    if house.areas is None:
        return [
            mo.md(
                f"No map of the regions is drawn, as the snapshot holds no"
                f" {REGIONS} {OUTLINES} to outline them."
            ),
            *tabled,
        ]
    return [
        area_map(
            areas=house.areas,
            frame=medians,
            measure=Measure(column="median", title="Median price", unit=Unit.POUNDS),
            titled=Titled(
                title=f"Median price by region in {year}",
                subtitle=(
                    f"The top of the {pounds(value=BAND)} band holding the middle"
                    " standard sale; Wales, not outlined, is in the table"
                    + _if_newest(year=year, newest=newest)
                ),
            ),
        ),
        *tabled,
    ]


def outside_text(*, sales: int) -> str:
    return (
        f"{whole(value=sales)} standard sales the postcode directory places outside"
        " England and Wales count in England and Wales's figures, but in no"
        " region's."
    )


def _over_time(
    *, house: HousePrices, region: str, named: str, newest: int
) -> list[object]:
    sales = prices.monthly_sales(by_region=house.by_region.frame, region=region)
    means = prices.monthly_means(by_region=house.by_region.frame, region=region)
    medians = prices.yearly_medians(by_band=house.by_band.frame, region=region)
    shown_named = shown(text=named)
    so_far = registered_so_far(newest=newest)
    return [
        monthly_lines(
            frame=sales,
            series=prices.property_series(sales=sales),
            measure=Measure(column="sales", title="Sales", unit=Unit.COUNT),
            titled=Titled(
                title="Sales each month",
                subtitle=f"Standard sales in {named}, by property type; {so_far}",
            ),
        ),
        table_view(
            frame=sales,
            title=f"Sales each month in {shown_named}",
            units={"sales": Unit.COUNT},
        ),
        monthly_lines(
            frame=means,
            series=list(prices.AGES.values()),
            measure=Measure(column="mean", title="Mean price", unit=Unit.POUNDS),
            titled=Titled(
                title="Mean price each month",
                subtitle=(
                    f"Standard sales in {named}: new builds and older homes;"
                    f" {so_far}, new builds most of all"
                ),
            ),
        ),
        table_view(
            frame=means,
            title=f"Mean price each month in {shown_named}",
            units={"mean": Unit.POUNDS},
        ),
        yearly_lines(
            frame=medians,
            series=prices.yearly_series(region=region),
            measure=Measure(column="median", title="Median price", unit=Unit.POUNDS),
            titled=Titled(
                title="Median price each year",
                subtitle=(
                    f"The top of the {pounds(value=BAND)} band holding the middle"
                    f" standard sale; {so_far}"
                ),
            ),
        ),
        table_view(
            frame=medians,
            title="Median price each year",
            units={"median": Unit.POUNDS},
        ),
    ]


def _in_bands(
    *, house: HousePrices, region: str, named: str, year: int, newest: int
) -> list[object]:
    bands = prices.shown_bands(by_band=house.by_band.frame, region=region, year=year)
    fall = prices.steepest_fall(bands=bands)
    tail = percent(value=prices.TAIL)
    said = (
        ""
        if fall is None
        else (
            f" In {year}, sales fell most steeply above"
            f" {pounds(value=fall.band_top)}: {whole(value=fall.below)} in the band"
            f" up to it, and {whole(value=fall.above)} in the next one up."
        )
    )
    return [
        mo.md(
            "## Where prices bunch\n\nPrices bunch at the top of a band where"
            " a pound more costs more than a pound, as stamp duty charged on the"
            f" whole price once did, or where sellers round their prices.{said}"
        ),
        band_bars(
            frame=bands,
            measure=Measure(column="share", title="Share of sales", unit=Unit.SHARE),
            counted=Measure(column="sales", title="Sales", unit=Unit.COUNT),
            titled=Titled(
                title=f"Prices paid in {year}",
                subtitle=(
                    f"Standard sales in {named} in {pounds(value=prices.SHOWN_BAND)}"
                    f" bands, each up to and including its top; the cheapest"
                    f" {tail} and the dearest {tail} left out"
                    + _if_newest(year=year, newest=newest)
                ),
            ),
        ),
        table_view(
            frame=bands.select("band", "sales", "share"),
            title=f"Prices paid in {year} in {shown(text=named)}",
            units={"sales": Unit.COUNT, "share": Unit.SHARE},
        ),
    ]

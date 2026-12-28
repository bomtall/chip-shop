from dataclasses import dataclass
from typing import TYPE_CHECKING

import marimo as mo
import polars as pl

from fryer.core.load import load_declaration
from fryer.run.code import table_of
from fryer.run.status import freshness
from fryer.store.exported import exported
from fryer.ui import crime
from fryer.ui.areas import OUTLINES, REGIONS, Area, areas_of
from fryer.ui.charts import (
    Measure,
    Titled,
    Unit,
    area_map,
    category_bars,
    monthly_lines,
)
from fryer.ui.dashboard import (
    Params,
    checked_section,
    licence_text,
    picker,
    table_view,
    version_text,
)
from fryer.ui.house_prices import REGION_NAMES, name_of, region_choices, year_options
from fryer.ui.html import shown
from fryer.ui.published import Compared, compared
from fryer.ui.snapshot import Published, Snapshot, newest_snapshot, published
from fryer.ui.written import percent, whole

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import Declaration
    from fryer.run.output import AssetFreshness

TITLE = "# Street crime in England and Wales"
# The address's query names the view, so it can be bookmarked or sent
REGION, TYPE, YEAR = "region", "type", "year"
CRIMES = Measure(column="crimes", title="Crimes", unit=Unit.COUNT)
PER_DAY = Measure(column="per_day", title="Crimes a day", unit=Unit.COUNT)
# The Home Office's study of the seasons in recorded crime, whose method the
# seasonal factors follow, and its warning, quoted
SEASONS = (
    "https://popcenter.asu.edu/sites/g/files/litvpz3631/files/problems/"
    "bicycle_theft/PDFs/Hird_Ruparel_2007.pdf"
)
MONTH_LENGTHS = (
    "the seasonal peaks and troughs could simply be due to the varying number"
    " of days in months"
)


@dataclass(frozen=True, kw_only=True)
class StreetCrime:
    # What the dashboard reads, once a session: the three aggregates as
    # readers see them, never the crimes they count, the figures they are
    # checked against, and police.uk's own words for each type and force; and
    # the regions, types and years they hold, to be picked from
    snapshot: Snapshot
    by_region: Published
    by_lsoa: Published
    by_outcome: Published
    declarations: tuple[Declaration, ...]
    freshness: tuple[AssetFreshness, ...]
    compared: tuple[Compared, ...]
    types: dict[str, str]
    forces: dict[str, str]
    regions: dict[str, str]
    years: tuple[str, ...]
    # England's regions outlined, read as the aggregates are; None where the
    # snapshot holds no outlines, and the map is left out
    outlines: Published | None
    areas: tuple[Area, ...] | None


def street_crime(*, root: Path, datasets: Path) -> StreetCrime | None:
    # root is an access class's tree, read through its ledger export and its
    # objects; None until every aggregate is published
    found = exported(root=root)
    snapshot = newest_snapshot(exported=found)
    if snapshot is None:
        return None
    by_region, by_lsoa, by_outcome = (
        published(root=root, exported=found, snapshot=snapshot, asset=asset)
        for asset in crime.AGGREGATES
    )
    if by_region is None or by_lsoa is None or by_outcome is None:
        return None
    outlines = published(root=root, exported=found, snapshot=snapshot, asset=REGIONS)
    declarations = {
        asset: load_declaration(path=datasets / f"{asset}.toml")
        for asset in crime.AGGREGATES
    }
    shown_with = (
        dict(declarations)
        if outlines is None
        else declarations
        | {REGIONS: load_declaration(path=datasets / f"{REGIONS}.toml")}
    )
    held = by_region.frame.select(
        pl.col("month").dt.year().unique().implode(),
        pl.col("region_code").unique().implode(),
    ).collect()
    words = _words(datasets=datasets)
    return StreetCrime(
        snapshot=snapshot,
        by_region=by_region,
        by_lsoa=by_lsoa,
        by_outcome=by_outcome,
        declarations=tuple(shown_with.values()),
        freshness=freshness(exported=found),
        compared=compared(exported=found, snapshot=snapshot, declarations=declarations),
        types=words["crime_type"],
        forces=words["reported_by"],
        regions=region_choices(regions=held["region_code"][0]),
        years=year_options(years=held["month"][0]),
        outlines=outlines,
        areas=None
        if outlines is None
        else areas_of(root=root, boundaries=outlines, key=OUTLINES),
    )


def _words(*, datasets: Path) -> dict[str, dict[str, str]]:
    # Each label of a type and a force as police.uk writes it, from the base
    # table's declaration, which maps police.uk's words to the labels
    table = table_of(
        declaration=load_declaration(path=datasets / f"{crime.STREET_CRIME}.toml")
    )
    return {
        column: {
            label: word for word, label in (table.columns[column].map or {}).items()
        }
        for column in ("crime_type", "reported_by")
    }


def region_picker(
    *, street: StreetCrime | None, params: Params
) -> mo.ui.dropdown | None:
    # A picker of its own, as marimo runs again what reads an element only
    # where a cell names it
    if street is None:
        return None
    return picker(label="Region", options=street.regions, params=params, name=REGION)


def type_picker(*, street: StreetCrime | None, params: Params) -> mo.ui.dropdown | None:
    if street is None:
        return None
    options = crime.type_choices(types=street.types)
    return picker(label="Crime type", options=options, params=params, name=TYPE)


def year_picker(*, street: StreetCrime | None, params: Params) -> mo.ui.dropdown | None:
    if street is None:
        return None
    options = {year: year for year in street.years}
    return picker(label="Year", options=options, params=params, name=YEAR)


@dataclass(frozen=True, kw_only=True)
class Picked:
    # The view the pickers name, with the region's and the type's names, and
    # what the type counts, as text says it
    region: str
    crime_type: str
    year: int
    region_name: str
    type_name: str
    counted: str
    # What the year lacks while police.uk is still publishing it, said
    # wherever the page draws it; None for a year it has published whole
    so_far: str | None


def street_crime_page(
    *,
    street: StreetCrime | None,
    region: mo.ui.dropdown | None,
    crime_type: mo.ui.dropdown | None,
    year: mo.ui.dropdown | None,
) -> mo.Html:
    if street is None or region is None or crime_type is None or year is None:
        aggregates = ", ".join(crime.AGGREGATES)
        return mo.md(
            f"{TITLE}\n\nNo street crime is published yet: it needs {aggregates}."
        )
    type_name = crime.name_of_type(crime_type=crime_type.value, types=street.types)
    picked = Picked(
        region=region.value,
        crime_type=crime_type.value,
        year=int(year.value),
        region_name=name_of(region=region.value),
        type_name=type_name,
        counted=counted_as(crime_type=crime_type.value, type_name=type_name),
        so_far=so_far(street=street, year=int(year.value)),
    )
    return mo.vstack(
        [
            mo.md(TITLE),
            mo.hstack([region, crime_type, year], justify="start"),
            *_shown(street=street, picked=picked),
        ]
    )


def so_far(*, street: StreetCrime, year: int) -> str | None:
    # Only the newest year is still being published; an older one short of
    # months, as the first archive's, is whole as police.uk holds it
    if year != int(street.years[0]):
        return None
    months = crime.months_published(by_region=street.by_region.frame, year=year)
    if months >= crime.YEAR_OF_MONTHS:
        return None
    return published_so_far(year=year, months=months)


def published_so_far(*, year: int, months: int) -> str:
    # police.uk publishes a year a month at a time
    return f"{year} holds only the {months} months police.uk has published so far"


def _after(*, picked: Picked) -> str:
    # After a subtitle of the year picked
    return "" if picked.so_far is None else f"; {picked.so_far}"


def counted_as(*, crime_type: str, type_name: str) -> str:
    # Anti-social behaviour is no crime, so its incidents are not called so
    if crime_type == crime.ALL_CRIMES:
        return "crimes"
    counted = "incidents" if crime_type == crime.ASB else "crimes"
    return f"{counted} of {type_name.lower()}"


def _shown(*, street: StreetCrime, picked: Picked) -> list[object]:
    return [
        mo.md(
            version_text(
                snapshot=street.snapshot,
                freshness=street.freshness,
                published=tuple(
                    each
                    for each in (
                        street.by_region,
                        street.by_lsoa,
                        street.by_outcome,
                        street.outlines,
                    )
                    if each is not None
                ),
            )
        ),
        mo.md(
            year_text(
                numbers=crime.year_in_numbers(
                    by_region=street.by_region.frame,
                    region=picked.region,
                    crime_type=picked.crime_type,
                    year=picked.year,
                ),
                picked=picked,
                types=street.types,
            )
        ),
        *_across_regions(street=street, picked=picked),
        *_over_time(street=street, picked=picked),
        *_by_force(street=street, picked=picked),
        *_concentrated(street=street, picked=picked),
        *_outcomes(street=street, picked=picked),
        mo.md(checked_section(compared=street.compared)),
        mo.md(
            "## Licence and attribution\n\n"
            + licence_text(declarations=street.declarations)
        ),
    ]


def year_text(
    *, numbers: crime.YearInNumbers | None, picked: Picked, types: dict[str, str]
) -> str:
    heading = f"## {shown(text=picked.region_name)} in {picked.year}\n\n"
    if numbers is None:
        return (
            f"{heading}No {shown(text=picked.counted)} in {picked.year} are"
            " published here."
        )
    counted = _counted(numbers=numbers, picked=picked, types=types)
    published = "published" if picked.so_far is None else "published so far"
    return (
        f"{heading}In the {numbers.months} months of {picked.year} {published}, by"
        f" {numbers.forces} forces, {counted} {_against(numbers=numbers)}"
    )


def _counted(
    *, numbers: crime.YearInNumbers, picked: Picked, types: dict[str, str]
) -> str:
    asb = (
        f"{whole(value=numbers.asb)} incidents of anti-social behaviour were"
        " recorded, which police.uk lists with crimes, though none is one."
    )
    if picked.crime_type == crime.ASB:
        return asb
    if picked.crime_type != crime.ALL_CRIMES or numbers.commonest is None:
        return (
            f"{whole(value=numbers.crimes)} {shown(text=picked.counted)} were"
            " recorded,"
            f" {percent(value=numbers.crimes / numbers.every)} of every crime"
            f" there. Beside them, {asb}"
        )
    commonest = shown(text=types[numbers.commonest.crime_type].lower())
    return (
        f"{whole(value=numbers.crimes)} crimes were recorded, the commonest"
        f" {commonest}, {percent(value=numbers.commonest.share)} of them. Beside"
        f" them, {asb}"
    )


def _against(*, numbers: crime.YearInNumbers) -> str:
    before = numbers.year - 1
    if numbers.change is None:
        return (
            f"Nothing of {before} is published here to set them against like for"
            " like: the same months, of the forces that supplied every one of"
            " them in both years."
        )
    if numbers.change == 0:
        moved = "were as many"
    else:
        rose = "rose" if numbers.change > 0 else "fell"
        moved = f"{rose} {percent(value=abs(numbers.change))}"
    return (
        f"Against the same months of {before}, of the {numbers.forces_compared}"
        f" forces that supplied every one of them in both years, they {moved}."
    )


def _across_regions(*, street: StreetCrime, picked: Picked) -> list[object]:
    counts = crime.regional_counts(
        by_region=street.by_region.frame,
        year=picked.year,
        crime_type=picked.crime_type,
        regions=REGION_NAMES,
    )
    title = f"{picked.type_name} by region in {picked.year}"
    table = table_view(
        frame=counts.select("region", "crimes"),
        title=title,
        units={"crimes": Unit.COUNT},
    )
    if street.areas is None:
        return [
            mo.md(
                f"No map of the regions is drawn, as the snapshot holds no"
                f" {REGIONS} {OUTLINES} to outline them."
            ),
            table,
        ]
    return [
        area_map(
            areas=street.areas,
            frame=counts,
            measure=CRIMES,
            titled=Titled(
                title=title,
                subtitle=(
                    "Crimes, not rates, as no population is declared here;"
                    " Wales, not outlined, is in the table" + _after(picked=picked)
                ),
            ),
        ),
        table,
    ]


def _over_time(*, street: StreetCrime, picked: Picked) -> list[object]:
    named = shown(text=picked.region_name)
    by_type = crime.monthly_by_type(
        by_region=street.by_region.frame, region=picked.region, types=street.types
    )
    days = crime.per_day(
        by_region=street.by_region.frame,
        region=picked.region,
        crime_type=picked.crime_type,
    )
    lines = crime.trend_lines(days=days)
    return [
        mo.md(
            "## Over time\n\nEach month as police.uk first published it. A month"
            " a force did not supply reads low, and the forces each supplied are"
            " under Forces below."
        ),
        monthly_lines(
            frame=by_type.frame,
            series=by_type.series,
            measure=CRIMES,
            titled=Titled(
                title="Crimes each month",
                subtitle=(
                    f"In {picked.region_name}, the commonest types and the rest"
                    " together, anti-social behaviour left out"
                ),
            ),
        ),
        table_view(
            frame=by_type.frame,
            title=f"Crimes each month in {named}",
            units={"crimes": Unit.COUNT},
        ),
        monthly_lines(
            frame=lines,
            series=(crime.RECORDED, crime.TREND),
            measure=PER_DAY,
            titled=Titled(
                title=f"{picked.type_name}, a day, and the trend",
                subtitle=(
                    f"In {picked.region_name}, each month's crimes a day, so a"
                    " short month is not a quiet one, and their centred"
                    " average over the twelve months about it"
                ),
            ),
        ),
        table_view(
            frame=lines,
            title=f"{shown(text=picked.type_name)} a day in {named}",
            units={"per_day": Unit.COUNT},
        ),
        *seasons(days=days, picked=picked),
    ]


def seasons(*, days: pl.DataFrame, picked: Picked) -> list[object]:
    factors = crime.seasonal_factors(days=days)
    method = (
        "Each month's crimes a day are set against the trend through them, as"
        f' the <a href="{SEASONS}">Home Office measured the seasons in recorded'
        " crime</a>, counting a day so the months' lengths do not make a"
        f" season, as it warned that &#8220;{MONTH_LENGTHS}&#8221;."
    )
    if factors is None:
        return [
            mo.md(
                f"## The seasons\n\n{method} The trend needs a year about each"
                " month, so a season needs two years of months, which are not"
                " published here yet."
            )
        ]
    # The first in the year of months as far above or below
    high = factors.sort("above", descending=True, maintain_order=True).row(
        0, named=True
    )
    low = factors.sort("above", maintain_order=True).row(0, named=True)
    return [
        mo.md(
            f"## The seasons\n\n{method} {shown(text=picked.type_name)} in"
            f" {shown(text=picked.region_name)} is most above the trend in"
            f" {high['category']}, by {percent(value=high['above'])}, and most"
            f" below it in {low['category']}, by {percent(value=-low['above'])}."
        ),
        category_bars(
            frame=factors.with_columns(series=pl.lit("Against the trend")),
            category="Month",
            series=("Against the trend",),
            measure=Measure(column="above", title="Against the trend", unit=Unit.SHARE),
            titled=Titled(
                title=f"{picked.type_name} against the trend, by month",
                subtitle=(
                    f"In {picked.region_name}, the median of the years, scaled so"
                    " the twelve months average the trend"
                ),
            ),
        ),
        table_view(
            frame=factors,
            title="Against the trend, by month",
            units={"above": Unit.SHARE, "years": Unit.COUNT},
        ),
    ]


def _by_force(*, street: StreetCrime, picked: Picked) -> list[object]:
    forces = crime.force_counts(
        by_region=street.by_region.frame,
        region=picked.region,
        year=picked.year,
        crime_type=picked.crime_type,
        forces=street.forces,
    )
    short = forces.frame.filter(pl.col("months") < forces.months).height
    named = shown(text=picked.region_name)
    return [
        mo.md(
            f"## Forces\n\n{forces.frame.height} forces recorded crimes or"
            f" anti-social behaviour in {named} in {picked.year}, each placed by"
            f" its LSOA; {short} of them supplied fewer than the {forces.months}"
            " months the year holds there, as the table shows."
        ),
        category_bars(
            frame=forces.frame.with_columns(series=pl.lit(CRIMES.title)),
            category="Force",
            series=(CRIMES.title,),
            measure=CRIMES,
            titled=Titled(
                title=f"{picked.type_name} by force in {picked.year}",
                subtitle=(
                    f"In {picked.region_name}, by the force that recorded them"
                    + _after(picked=picked)
                ),
            ),
        ),
        table_view(
            frame=forces.frame,
            title=f"Forces in {named} in {picked.year}",
            units={"crimes": Unit.COUNT, "months": Unit.COUNT},
        ),
    ]


def _concentrated(*, street: StreetCrime, picked: Picked) -> list[object]:
    held = crime.concentration(
        by_lsoa=street.by_lsoa.frame,
        region=picked.region,
        year=picked.year,
        types=street.types,
    )
    return [
        mo.md(f"## Where crime concentrates\n\n{held_text(held=held, picked=picked)}"),
        category_bars(
            frame=held.frame.with_columns(series=pl.lit("LSOAs")),
            category="Crime type",
            series=("LSOAs",),
            measure=Measure(column="half", title="Share of LSOAs", unit=Unit.SHARE),
            titled=Titled(
                title=f"The LSOAs holding half of each type in {picked.year}",
                subtitle=(
                    f"In {picked.region_name}, as a share of every LSOA where"
                    " anything was recorded, the most concentrated first"
                    + _after(picked=picked)
                ),
            ),
        ),
        table_view(
            frame=held.frame.select("category", "crimes", "half", "top"),
            title=f"How concentrated each type is in {picked.year}",
            units={"crimes": Unit.COUNT, "half": Unit.SHARE, "top": Unit.SHARE},
        ),
    ]


def held_text(*, held: crime.Concentration, picked: Picked) -> str:
    of_type = crime.held_by(concentration=held, crime_type=picked.crime_type)
    named = shown(text=picked.counted)
    areas = (
        f"Of the {whole(value=held.lsoas)} LSOAs where anything was recorded in"
        f" {shown(text=picked.region_name)} in {picked.year},"
    )
    if of_type is None:
        return f"{areas} none had any {named}."
    return (
        f"{areas} half the {named} were in {percent(value=of_type.half)} of them,"
        f" and the hundredth of them holding the most held"
        f" {percent(value=of_type.top)}."
    )


def _outcomes(*, street: StreetCrime, picked: Picked) -> list[object]:
    found = crime.outcomes(
        by_outcome=street.by_outcome.frame,
        region=picked.region,
        year=picked.year,
        crime_type=picked.crime_type,
        types=street.types,
    )
    named = shown(text=picked.counted)
    if found.crimes:
        said = (
            f" Of the {whole(value=found.crimes)} {named} with one,"
            f" {percent(value=found.shares.get(crime.UNDER_INVESTIGATION, 0))}"
            " were still under investigation, and"
            f" {percent(value=found.shares.get(crime.CHARGED, 0))} charged or at"
            " court."
        )
    else:
        said = f" None of the {named} has an outcome here."
    return [
        mo.md(
            f"## Outcomes as first published\n\nEach crime's outcome as police.uk"
            " first published its month, a month or so after it; later months"
            " update it, which no key reads. Anti-social behaviour has none, nor"
            f" do British Transport Police's crimes.{said}"
        ),
        category_bars(
            frame=found.frame,
            category="Crime type",
            series=crime.GROUPS,
            measure=Measure(column="share", title="Share of crimes", unit=Unit.SHARE),
            titled=Titled(
                title=f"Outcomes as first published in {picked.year}",
                subtitle=(
                    f"In {picked.region_name}, each type's crimes by outcome"
                    + _after(picked=picked)
                ),
            ),
        ),
        table_view(
            frame=found.frame,
            title=f"Outcomes in {picked.year}",
            units={"share": Unit.SHARE, "crimes": Unit.COUNT},
        ),
    ]

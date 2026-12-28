from dataclasses import dataclass
from typing import TYPE_CHECKING

import marimo as mo
import polars as pl

from fryer.core.load import load_declaration
from fryer.run.status import freshness
from fryer.store.exported import exported
from fryer.ui import collisions as roads
from fryer.ui.areas import OUTLINES, REGIONS, Area, areas_of
from fryer.ui.charts import (
    Categories,
    Measure,
    Titled,
    Unit,
    area_map,
    monthly_lines,
    ordered_lines,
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
from fryer.ui.html import html_table, shown
from fryer.ui.published import Compared, compared
from fryer.ui.snapshot import Published, Snapshot, newest_snapshot, published
from fryer.ui.written import percent, times, whole

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from pathlib import Path

    from fryer.core.declaration import Declaration
    from fryer.run.output import AssetFreshness

TITLE = "# Road collisions in Great Britain"
# The address's query names the view, so it can be bookmarked or sent
REGION, YEAR = "region", "year"
SHARE = Measure(column="share", title="Fatal share", unit=Unit.SHARE)
ADJUSTED_SHARE = Measure(
    column="share", title="Fatal or serious share, adjusted", unit=Unit.SHARE
)
COUNTED = {"collisions": Unit.COUNT, "fatal": Unit.COUNT, "share": Unit.SHARE}
WHY_ADJUSTED = (
    "Since 2016 most police forces have moved to recording each casualty's"
    " injuries, as the CRASH system does, rather than an officer judging how"
    " serious a collision was, and so record more collisions as serious. DfT's"
    " adjusted count estimates how many would have been serious had every force"
    " recorded injuries, so years and regions compare; the count as recorded"
    " does not."
)


@dataclass(frozen=True, kw_only=True)
class Collisions:
    # What the dashboard reads, once a session: the two aggregates as readers
    # see them, never the collisions they count, and the figures they are
    # checked against; and the regions and years they hold, to be picked from
    snapshot: Snapshot
    by_circumstance: Published
    by_region: Published
    declarations: tuple[Declaration, ...]
    freshness: tuple[AssetFreshness, ...]
    compared: tuple[Compared, ...]
    regions: dict[str, str]
    years: tuple[str, ...]
    # England's regions outlined, read as the aggregates are; None where the
    # snapshot holds no outlines, and the map is left out
    outlines: Published | None
    areas: tuple[Area, ...] | None


def collisions(*, root: Path, datasets: Path) -> Collisions | None:
    # root is an access class's tree, read through its ledger export and its
    # objects; None until both aggregates are published
    found = exported(root=root)
    snapshot = newest_snapshot(exported=found)
    if snapshot is None:
        return None
    by_circumstance, by_region = (
        published(root=root, exported=found, snapshot=snapshot, asset=asset)
        for asset in (roads.BY_CIRCUMSTANCE, roads.BY_REGION)
    )
    if by_circumstance is None or by_region is None:
        return None
    outlines = published(root=root, exported=found, snapshot=snapshot, asset=REGIONS)
    declarations = {
        asset: load_declaration(path=datasets / f"{asset}.toml")
        for asset in (roads.BY_CIRCUMSTANCE, roads.BY_REGION)
    }
    shown_declarations = (
        dict(declarations)
        if outlines is None
        else declarations
        | {REGIONS: load_declaration(path=datasets / f"{REGIONS}.toml")}
    )
    held = by_region.frame.select(
        pl.col("month").dt.year().unique().sort(descending=True).implode(),
        pl.col("region_code").unique().implode(),
    ).collect()
    return Collisions(
        snapshot=snapshot,
        by_circumstance=by_circumstance,
        by_region=by_region,
        declarations=tuple(shown_declarations.values()),
        freshness=freshness(exported=found),
        compared=compared(exported=found, snapshot=snapshot, declarations=declarations),
        regions=roads.region_choices(regions=held["region_code"][0]),
        # Newest first, as each year is published once it is final
        years=tuple(str(year) for year in held["month"][0]),
        outlines=outlines,
        areas=None
        if outlines is None
        else areas_of(root=root, boundaries=outlines, key=OUTLINES),
    )


def region_picker(
    *, collisions: Collisions | None, params: Params
) -> mo.ui.dropdown | None:
    # A picker of its own, as marimo runs again what reads an element only
    # where a cell names it
    if collisions is None:
        return None
    return picker(
        label="Region", options=collisions.regions, params=params, name=REGION
    )


def year_picker(
    *, collisions: Collisions | None, params: Params
) -> mo.ui.dropdown | None:
    if collisions is None:
        return None
    options = {year: year for year in collisions.years}
    return picker(label="Year", options=options, params=params, name=YEAR)


def collisions_page(
    *,
    collisions: Collisions | None,
    region: mo.ui.dropdown | None,
    year: mo.ui.dropdown | None,
) -> mo.Html:
    if collisions is None or region is None or year is None:
        return mo.md(
            f"{TITLE}\n\nNo road collisions are published yet: they need"
            f" {roads.BY_CIRCUMSTANCE} and {roads.BY_REGION}."
        )
    return mo.vstack(
        [
            mo.md(TITLE),
            mo.hstack([region, year], justify="start"),
            *_shown(collisions=collisions, region=region.value, year=int(year.value)),
        ]
    )


def _shown(*, collisions: Collisions, region: str, year: int) -> list[object]:
    named = roads.name_of(region=region)
    numbers = roads.in_numbers(
        by_region=collisions.by_region.frame, region=region, year=year
    )
    left_out = (
        roads.unplaced(
            by_circumstance=collisions.by_circumstance.frame,
            by_region=collisions.by_region.frame,
            year=year,
        )
        if region == roads.GREAT_BRITAIN
        else 0
    )
    return [
        mo.md(
            version_text(
                snapshot=collisions.snapshot,
                freshness=collisions.freshness,
                published=tuple(
                    each
                    for each in (
                        collisions.by_circumstance,
                        collisions.by_region,
                        collisions.outlines,
                    )
                    if each is not None
                ),
            )
        ),
        mo.md(year_text(numbers=numbers, named=named, year=year, unplaced=left_out)),
        *_across_regions(collisions=collisions, year=year),
        *_over_time(collisions=collisions, region=region, named=named),
        *_circumstances(collisions=collisions),
        mo.md(checked_section(compared=collisions.compared)),
        mo.md(
            "## Licence and attribution\n\n"
            + licence_text(declarations=collisions.declarations)
        ),
    ]


def year_text(
    *, numbers: roads.YearInNumbers | None, named: str, year: int, unplaced: int
) -> str:
    heading = f"## {shown(text=named)} in {year}\n\n"
    if numbers is None:
        return f"{heading}No collision of {year} is published here."
    before = (
        ""
        if numbers.share_before is None
        else f", against {percent(value=numbers.share_before)} in {year - 1}"
    )
    left_out = (
        ""
        if not unplaced
        else (
            f" {whole(value=unplaced)} more were reported in a district and LSOA"
            " the newest postcode directory places in no region, and are counted"
            " only in the circumstances below."
        )
    )
    return (
        heading
        + f"{whole(value=numbers.collisions)} collisions in which someone was hurt"
        f" were reported to the police, with {whole(value=numbers.casualties)}"
        f" casualties, and {whole(value=numbers.fatal)} of them were fatal. As DfT"
        " adjusts them for how each force records injuries,"
        f" {whole(value=round(numbers.adjusted))} were fatal or serious,"
        f" {percent(value=numbers.share)} of them all{before}; as the police"
        f" recorded them, {whole(value=numbers.recorded)}.{left_out}"
    )


def _across_regions(*, collisions: Collisions, year: int) -> list[object]:
    shares = roads.regional_shares(by_region=collisions.by_region.frame, year=year)
    title = f"Fatal or serious share by region in {year}"
    table = table_view(
        frame=shares.select("region", "collisions", "share"),
        title=title,
        units=COUNTED,
    )
    if collisions.areas is None:
        return [
            mo.md(
                f"No map of the regions is drawn, as the snapshot holds no"
                f" {REGIONS} {OUTLINES} to outline them."
            ),
            table,
        ]
    return [
        area_map(
            areas=collisions.areas,
            frame=shares,
            measure=ADJUSTED_SHARE,
            titled=Titled(
                title=title,
                subtitle=(
                    "As DfT adjusts it; Wales and Scotland, not outlined, are in"
                    " the table"
                ),
            ),
        ),
        table,
    ]


def _over_time(*, collisions: Collisions, region: str, named: str) -> list[object]:
    frame = collisions.by_region.frame
    counted = roads.monthly(by_region=frame, region=region)
    shares = roads.yearly_shares(by_region=frame, region=region)
    shown_named = shown(text=named)
    return [
        mo.md(
            "## Over time\n\n"
            + WHY_ADJUSTED
            + reporting_text(shares=shares, named=shown_named)
        ),
        monthly_lines(
            frame=counted,
            series=[roads.FATAL_OR_SERIOUS, roads.SLIGHT],
            measure=Measure(column="collisions", title="Collisions", unit=Unit.COUNT),
            titled=Titled(
                title="Collisions each month",
                subtitle=f"In {named}, by severity, as DfT adjusts it",
            ),
        ),
        table_view(
            frame=counted,
            title=f"Collisions each month in {shown_named}",
            units={"collisions": Unit.COUNT},
        ),
        yearly_lines(
            frame=shares,
            series=[roads.RECORDED, roads.ADJUSTED],
            measure=Measure(
                column="share", title="Fatal or serious share", unit=Unit.SHARE
            ),
            titled=Titled(
                title="Fatal or serious share each year",
                subtitle=(
                    f"In {named}, as the police recorded it and as DfT adjusts it"
                    " for how each force records injuries"
                ),
            ),
        ),
        table_view(
            frame=shares,
            title=f"Fatal or serious share each year in {shown_named}",
            units={"share": Unit.SHARE},
        ),
    ]


def reporting_text(*, shares: pl.DataFrame, named: str) -> str:
    # The gap between the shares recorded and adjusted, at either end of the
    # years published, which narrows as more forces record injuries
    by_year = {(year, series): share for year, series, share in shares.iter_rows()}
    years = sorted({year for year, _ in by_year})
    said = [
        f"{percent(value=by_year[year, roads.RECORDED])} as recorded and"
        f" {percent(value=by_year[year, roads.ADJUSTED])} adjusted in {year}"
        for year in dict.fromkeys((years[0], years[-1]))
    ]
    return (
        f" Of {named}'s collisions, the share fatal or serious was"
        f" {' and '.join(said)}."
    )


def _circumstances(*, collisions: Collisions) -> list[object]:
    frame = collisions.by_circumstance.frame
    years = years_text(years=roads.years_of(by_circumstance=frame))
    hourly = roads.hourly(by_circumstance=frame)
    contrasts = {
        each: roads.ratios(by_circumstance=frame, comparison=each)
        for each in roads.COMPARISONS
    }
    by_light, by_area = (
        roads.by_speed_limit(by_circumstance=frame, grouping=grouping)
        for grouping in (roads.LIGHT, roads.AREA)
    )
    limits = Categories(title="Speed limit", order=roads.limits())
    where = f"Great Britain, {years}"
    left_out = (
        f"a group of fewer than {whole(value=roads.FEWEST)} collisions is left out"
    )
    return [
        mo.md(
            circumstances_text(night=contrasts[roads.NIGHT_AGAINST_DAY], years=years)
        ),
        ordered_lines(
            frame=hourly,
            categories=Categories(title="Hour beginning", order=roads.hours()),
            series=[roads.WEEKDAYS, roads.WEEKENDS],
            measure=SHARE,
            titled=Titled(
                title="Fatal share by hour of the day",
                subtitle=f"{where}, on weekdays and at weekends; {left_out}",
            ),
        ),
        table_view(
            frame=hourly,
            title="Fatal share by hour of the day",
            units=COUNTED,
        ),
        mo.Html(ratios_table(contrasts=list(contrasts.values()))),
        ordered_lines(
            frame=by_light,
            categories=limits,
            series=list(roads.LIGHT.series.values()),
            measure=SHARE,
            titled=Titled(
                title="Fatal share by speed limit and light",
                subtitle=f"{where}; {left_out}",
            ),
        ),
        table_view(
            frame=by_light,
            title="Fatal share by speed limit and light",
            units=COUNTED,
        ),
        ordered_lines(
            frame=by_area,
            categories=limits,
            series=list(roads.AREA.series.values()),
            measure=SHARE,
            titled=Titled(
                title="Fatal share by speed limit, urban and rural",
                subtitle=f"{where}; {left_out}",
            ),
        ),
        table_view(
            frame=by_area,
            title="Fatal share by speed limit, urban and rural",
            units=COUNTED,
        ),
    ]


def years_text(*, years: Sequence[int]) -> str:
    # Years in order, said by their ends
    if len(years) == 1:
        return str(years[0])
    return f"{years[0]} to {years[-1]}"


def circumstances_text(*, night: roads.Ratios, years: str) -> str:
    heading = (
        "## When and where a collision is deadliest\n\nEach share here is of"
        " collisions that were fatal, which every force records alike, so the"
        f" years {years} are counted together. A circumstance can look deadly for"
        " the roads it is found on, so each is also compared on like roads alone,"
        " pooling the comparison over groups of collisions on them."
    )
    exposed, unexposed = night.exposed_share, night.unexposed_share
    recorded, like = night.recorded, night.like_for_like
    if exposed is None or unexposed is None or recorded is None or like is None:
        return heading
    return (
        f"{heading} At night, between midnight and 5am,"
        f" {percent(value=exposed)} of collisions were fatal, against"
        f" {percent(value=unexposed)} between 7am and 7pm:"
        f" {times(value=recorded)} as many, and still {times(value=like)} on"
        " roads of the same speed limit and area."
    )


def ratios_table(*, contrasts: list[roads.Ratios]) -> str:
    rows = [
        (
            each.comparison.name,
            _maybe(value=each.exposed_share, written=percent),
            _maybe(value=each.unexposed_share, written=percent),
            _maybe(value=each.recorded, written=times),
            _maybe(value=each.like_for_like, written=times),
            each.comparison.held_text,
        )
        for each in contrasts
    ]
    return html_table(
        header=(
            "Collisions compared",
            "Fatal, the first",
            "Fatal, the second",
            "Ratio as recorded",
            "Ratio like for like",
            "Like roads have",
        ),
        rows=rows,
    )


def _maybe(*, value: float | None, written: Callable[..., str]) -> str:
    return "—" if value is None else written(value=value)

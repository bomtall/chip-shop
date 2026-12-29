from dataclasses import dataclass
from typing import TYPE_CHECKING

import marimo as mo
import polars as pl

from fryer.ui import collisions as roads
from fryer.ui.areas import OUTLINES, REGIONS, Area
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
    NO_VALUE,
    Params,
    checked_section,
    dashboard_reads,
    licence_text,
    not_published,
    picker,
    table_view,
    version_text,
)
from fryer.ui.html import code, html_table, shown
from fryer.ui.regions import GREAT_BRITAIN, name_of, region_choices, year_options
from fryer.ui.written import percent, times, whole

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from pathlib import Path

    from fryer.core.declaration import Declaration
    from fryer.run.output import AssetFreshness
    from fryer.ui.published import Compared
    from fryer.ui.snapshot import Published, Snapshot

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
    # None until both aggregates are published
    reads = dashboard_reads(
        root=root, datasets=datasets, aggregates=roads.AGGREGATES, mapped=True
    )
    if reads is None:
        return None
    by_circumstance = reads.aggregates[roads.BY_CIRCUMSTANCE]
    by_region = reads.aggregates[roads.BY_REGION]
    held = by_region.frame.select(
        pl.col("month").dt.year().unique().implode(),
        pl.col("region_code").unique().implode(),
    ).collect()
    return Collisions(
        snapshot=reads.snapshot,
        by_circumstance=by_circumstance,
        by_region=by_region,
        declarations=reads.declarations,
        freshness=reads.freshness,
        compared=reads.compared,
        regions=region_choices(regions=held["region_code"][0], whole=GREAT_BRITAIN),
        years=year_options(years=held["month"][0]),
        outlines=reads.outlines,
        areas=reads.areas,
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
    named = name_of(region=region)
    numbers = roads.in_numbers(
        by_region=collisions.by_region.frame, region=region, year=year
    )
    left_out = (
        unplaced_text(
            by_circumstance=collisions.by_circumstance,
            by_region=collisions.by_region,
            year=year,
        )
        if region == GREAT_BRITAIN
        else ""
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
        mo.md(year_text(numbers=numbers, named=named, year=year, left_out=left_out)),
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
    *, numbers: roads.YearInNumbers | None, named: str, year: int, left_out: str
) -> str:
    # left_out is what is said of Great Britain's collisions placed in no
    # region, after the year's figures
    heading = f"## {shown(text=named)} in {year}\n\n"
    if numbers is None:
        return f"{heading}No collision of {year} is published here."
    before = (
        ""
        if numbers.share_before is None
        else f", against {percent(value=numbers.share_before)} in {year - 1}"
    )
    return (
        heading
        + f"{whole(value=numbers.collisions)} collisions in which someone was hurt"
        f" were reported to the police, with {whole(value=numbers.casualties)}"
        f" casualties, and {whole(value=numbers.fatal)} of the collisions fatal."
        " As DfT adjusts them for how each force records injuries,"
        f" {whole(value=round(numbers.adjusted))} were fatal or serious,"
        f" {percent(value=numbers.share)} of them all{before}; as the police"
        f" recorded them, {whole(value=numbers.recorded)}."
        + ("" if not left_out else f" {left_out}")
    )


def unplaced_text(
    *, by_circumstance: Published, by_region: Published, year: int
) -> str:
    # The collisions of the year placed in no region, only where both
    # aggregates' keys of it count the same collisions: otherwise one less
    # the other is no count of anything
    match roads.alike(by_circumstance=by_circumstance, by_region=by_region, year=year):
        case roads.Alike.UNPUBLISHED:
            return " ".join(
                not_published(asset=each.asset, year=year)
                for each in (by_circumstance, by_region)
                if str(year) not in each.keys
            )
        case roads.Alike.APART:
            return (
                f"Key {year} of {code(text=roads.BY_CIRCUMSTANCE)} and of"
                f" {code(text=roads.BY_REGION)} were built from different"
                f" versions of {code(text=roads.ROAD_COLLISIONS)}, as a check may"
                " hold the newest of one, so the collisions of the year placed in"
                " no region are not counted."
            )
        case _:  # roads.Alike.ALIKE
            return lost_text(
                unplaced=roads.unplaced(
                    by_circumstance=by_circumstance.frame,
                    by_region=by_region.frame,
                    year=year,
                )
            )


def lost_text(*, unplaced: int) -> str:
    if not unplaced:
        return ""
    return (
        f"{whole(value=unplaced)} more were reported in a district and LSOA the"
        " newest postcode directory places in no region, and are counted only in"
        " the circumstances below."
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
            # Adjusted first, so it takes the colour it takes in the chart of
            # each month above
            series=[roads.ADJUSTED, roads.RECORDED],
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
    limits = Categories(title="Speed limit", order=tuple(roads.LIMITS.values()))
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
            categories=Categories(
                title="Hour beginning", order=tuple(roads.HOURS.values())
            ),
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
    all_roads, like = night.all_roads, night.like_for_like
    if exposed is None or unexposed is None or all_roads is None or like is None:
        return heading
    # The hours as the comparison is made of them
    small_hours, day = roads.NIGHT, roads.DAY
    return (
        f"{heading} At night, between {small_hours.starts} and {small_hours.ends},"
        f" {percent(value=exposed)} of collisions were fatal, against"
        f" {percent(value=unexposed)} between {day.starts} and {day.ends}: a"
        f" collision at night was {times(value=all_roads)} as likely to be fatal"
        f" as one by day, and {times(value=like)} as likely on roads of"
        f" {night.comparison.held_text}."
    )


def ratios_table(*, contrasts: list[roads.Ratios]) -> str:
    rows = [
        (
            each.comparison.name,
            _maybe(value=each.exposed_share, written=percent),
            _maybe(value=each.unexposed_share, written=percent),
            _maybe(value=each.all_roads, written=times),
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
            "Ratio on all roads",
            "Ratio on like roads",
            "Like roads have",
        ),
        rows=rows,
    )


def _maybe(*, value: float | None, written: Callable[..., str]) -> str:
    return NO_VALUE if value is None else written(value=value)

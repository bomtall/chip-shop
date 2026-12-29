import html
from dataclasses import dataclass
from typing import TYPE_CHECKING

import marimo as mo
import polars as pl

from fryer.core.load import load_declaration
from fryer.derive.schools import Headline, Sector
from fryer.run.code import table_of
from fryer.run.status import freshness
from fryer.store.exported import exported
from fryer.ui import schools as ranks
from fryer.ui.areas import OUTLINES, REGIONS, Area, areas_of
from fryer.ui.charts import Measure, Titled, Unit, area_map, yearly_lines
from fryer.ui.dashboard import (
    NO_VALUE,
    Params,
    checked_section,
    licence_text,
    picker,
    table_view,
    version_text,
)
from fryer.ui.house_prices import name_of
from fryer.ui.html import html_table, shown
from fryer.ui.published import Compared, compared
from fryer.ui.snapshot import Published, Snapshot, newest_snapshot, published
from fryer.ui.written import percent, whole

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence
    from pathlib import Path

    from fryer.core.declaration import Declaration
    from fryer.run.output import AssetFreshness

TITLE = "# Secondary schools in England"
# The address's query names the view, so it can be bookmarked or sent
MEASURE, YEAR, COUNCIL, SCHOOL = "measure", "year", "council", "school"
# The column of the results whose type groups the aggregates keep, by the
# labels it maps
TYPES = "establishment_type_group"
# Where the DfE says what changes the figures, in its own words
RELEASE = "https://explore-education-statistics.service.gov.uk/find-statistics/key-stage-4-performance/2025-26"
METHODOLOGY = "https://explore-education-statistics.service.gov.uk/methodology/key-stage-4-performance-methodology"
NO_PROGRESS = (
    "Progress measures will not be published for the 2024/25 and 2025/26"
    " academic years as KS4 pupils in these years did not have KS2 assessments"
    " due to the COVID-19 pandemic."
)
# Of the national figures, and then of a school's, which can move further
REVISED = (
    "The national figures usually change by no more than plus or minus one"
    " percentage point or one decimal point between provisional, revised and"
    " final data. Changes in the local authority and school level figures can"
    " be slightly larger."
)
HELD_BACK = (
    "In the school level data on the school performance data website, any"
    " figures relating to a cohort of 5 pupils or fewer will be suppressed."
)
NOT_RANKED = (
    "only state-funded mainstream schools are ranked, as a special school's"
    " pupils sit other exams, and an independent school's figures leave out"
    " the certificates many of them take in place of GCSEs"
)
SMALL = (
    "A school is ranked however few its pupils, so a small one's percentile"
    " swings more by chance from year to year, and Progress 8 is ranked by its"
    " score alone, without the confidence interval the DfE publishes with it."
)


@dataclass(frozen=True, kw_only=True)
class Schools:
    # What the dashboard reads, once a session: the two aggregates as readers
    # see them, each year from the newest key holding it, never the results
    # they rank, and the figures they are checked against
    snapshot: Snapshot
    percentiles: Published
    by_area: Published
    schools: pl.DataFrame
    areas_ranked: pl.DataFrame
    declarations: tuple[Declaration, ...]
    freshness: tuple[AssetFreshness, ...]
    compared: tuple[Compared, ...]
    # The type groups as the performance tables name them
    types: Mapping[str, str]
    # England's regions outlined, read as the aggregates are; None where the
    # snapshot holds no outlines, and the map is left out
    outlines: Published | None
    areas: tuple[Area, ...] | None


@dataclass(frozen=True, kw_only=True)
class Picked:
    # What the page's pickers hold
    measure: Headline
    year: int
    urn: int


def schools_view(*, root: Path, datasets: Path) -> Schools | None:
    # root is an access class's tree, read through its ledger export and its
    # objects; None until both aggregates are published
    found = exported(root=root)
    snapshot = newest_snapshot(exported=found)
    if snapshot is None:
        return None
    percentiles, by_area = (
        published(root=root, exported=found, snapshot=snapshot, asset=asset)
        for asset in (ranks.PERCENTILES, ranks.BY_AREA)
    )
    if percentiles is None or by_area is None:
        return None
    outlines = published(root=root, exported=found, snapshot=snapshot, asset=REGIONS)
    declarations = {
        asset: load_declaration(path=datasets / f"{asset}.toml")
        for asset in (ranks.PERCENTILES, ranks.BY_AREA)
    }
    shown_declarations = (
        dict(declarations)
        if outlines is None
        else declarations
        | {REGIONS: load_declaration(path=datasets / f"{REGIONS}.toml")}
    )
    return Schools(
        snapshot=snapshot,
        percentiles=percentiles,
        by_area=by_area,
        schools=ranks.newest_rows(root=root, published=percentiles),
        areas_ranked=ranks.newest_rows(root=root, published=by_area),
        declarations=tuple(shown_declarations.values()),
        freshness=freshness(exported=found),
        compared=compared(exported=found, snapshot=snapshot, declarations=declarations),
        types=_types(datasets=datasets),
        outlines=outlines,
        areas=None
        if outlines is None
        else areas_of(root=root, boundaries=outlines, key=OUTLINES),
    )


def _types(*, datasets: Path) -> dict[str, str]:
    # Each label the results' declaration gives a type group, back to the
    # name the source writes
    declared = load_declaration(path=datasets / f"{ranks.RESULTS}.toml")
    mapped = table_of(declaration=declared).columns[TYPES].map or {}
    return {label: written for written, label in mapped.items()}


def measure_picker(*, view: Schools | None, params: Params) -> mo.ui.dropdown | None:
    # A picker of its own, as marimo runs again what reads an element only
    # where a cell names it
    if view is None:
        return None
    options = {ranks.MEASURE_NAMES[each]: each.value for each in Headline}
    return picker(label="Measure", options=options, params=params, name=MEASURE)


def year_picker(*, view: Schools | None, params: Params) -> mo.ui.dropdown | None:
    # Newest first
    if view is None:
        return None
    years = sorted(view.schools["year"].unique(), reverse=True)
    options = {ranks.year_label(year=year): str(year) for year in years}
    return picker(label="Year", options=options, params=params, name=YEAR)


def council_picker(*, view: Schools | None, params: Params) -> mo.ui.dropdown | None:
    if view is None:
        return None
    options = ranks.council_choices(schools=view.schools)
    return picker(label="Council", options=options, params=params, name=COUNCIL)


def school_picker(
    *, view: Schools | None, council: mo.ui.dropdown | None, params: Params
) -> mo.ui.dropdown | None:
    # The schools of the council picked, so the list is short enough to read
    if view is None or council is None:
        return None
    options = ranks.school_choices(schools=view.schools, council=council.value)
    return picker(label="School", options=options, params=params, name=SCHOOL)


def schools_page(
    *,
    view: Schools | None,
    measure: mo.ui.dropdown | None,
    year: mo.ui.dropdown | None,
    council: mo.ui.dropdown | None,
    school: mo.ui.dropdown | None,
) -> mo.Html:
    if (
        view is None
        or measure is None
        or year is None
        or council is None
        or school is None
    ):
        return mo.md(
            f"{TITLE}\n\nNo school results are published yet: they need"
            f" {ranks.PERCENTILES} and {ranks.BY_AREA}."
        )
    picked = Picked(
        measure=Headline(measure.value),
        year=int(year.value),
        urn=int(school.value),
    )
    return mo.vstack(
        [
            mo.md(TITLE),
            mo.hstack([measure, year, council, school], justify="start"),
            *_shown(view=view, picked=picked),
        ]
    )


def _shown(*, view: Schools, picked: Picked) -> list[object]:
    return [
        mo.md(
            version_text(
                snapshot=view.snapshot,
                freshness=view.freshness,
                published=tuple(
                    each
                    for each in (view.percentiles, view.by_area, view.outlines)
                    if each is not None
                ),
            )
        ),
        mo.md(ranked_text(view=view, picked=picked)),
        *_school(view=view, picked=picked),
        *_areas(view=view, picked=picked),
        mo.md(persistence_text(view=view, measure=picked.measure, year=picked.year)),
        mo.md(caveats_text(view=view, picked=picked)),
        mo.md(checked_section(compared=view.compared)),
        mo.md(
            "## Licence and attribution\n\n"
            + licence_text(declarations=view.declarations)
        ),
    ]


def ranked_text(*, view: Schools, picked: Picked) -> str:
    named = ranks.MEASURE_NAMES[picked.measure]
    ranked = ranks.ranked_count(
        schools=view.schools, year=picked.year, measure=picked.measure
    )
    return (
        "Each school's results are ranked within their year, among England's"
        " state-funded mainstream schools, and a school's percentile is the"
        " share of them it did better than, those it tied with counted half."
        " A year in which every school does better, or whose grades are given"
        " otherwise, moves no school: one rises only by doing better than the"
        f" others. In {ranks.year_label(year=picked.year)},"
        f" {whole(value=ranked)} schools were ranked on {named}"
        f"{_if_provisional(view=view, years=(picked.year,))}."
    )


def provisional_text(*, years: Sequence[int]) -> str:
    # What a year of provisional figures is said to be, wherever the page
    # draws it, as a school's figures say which they are: the DfE publishes a
    # year's figures provisional first and revises them months later
    listed = " and ".join(f"{ranks.year_label(year=year)}'s" for year in years)
    return f"{listed} figures are provisional, to be revised"


def _if_provisional(*, view: Schools, years: Iterable[int]) -> str:
    # After a title, a subtitle or a line of the years given
    drawn = set(years)
    held = [
        year for year in ranks.provisional_years(schools=view.schools) if year in drawn
    ]
    return f"; {provisional_text(years=held)}" if held else ""


def school_text(*, name: str, found: ranks.SchoolInYear | None, picked: Picked) -> str:
    # name is the school's in its newest year, as one closed since is named
    year = ranks.year_label(year=picked.year)
    heading = f"## {shown(text=name)} in {year}\n\n"
    if found is None:
        return f"{heading}No results of it are published for {year}."
    where = shown(text=found.council)
    if found.region is not None:
        where = f"{where}, in {shown(text=found.region)}"
    said = [f"In {where}, of the type the tables call {shown(text=found.school_type)}."]
    if found.provisional:
        said.append(f"{provisional_text(years=(picked.year,))}.")
    if found.pupils is not None:
        said.append(
            f"It had {whole(value=found.pupils)} pupils at the end of key stage 4."
        )
    said.append(_placed(found=found, picked=picked))
    return heading + " ".join(said)


def _placed(*, found: ranks.SchoolInYear, picked: Picked) -> str:
    named = ranks.MEASURE_NAMES[picked.measure]
    year = ranks.year_label(year=picked.year)
    if found.sector is not Sector.MAINSTREAM:
        return f"It is not ranked: {NOT_RANKED}."
    if found.value is None or found.percentile is None:
        if not found.ranked:
            return f"No school's {named} is published for {year}."
        return (
            f"Its {named} of {year} is not published: the tables hold back"
            " the figures of 5 pupils or fewer, and give none where one does"
            " not apply."
        )
    value = ranks.measure_text(measure=picked.measure, value=found.value)
    return (
        f"Its {named} was {value}, at a percentile of"
        f" {percent(value=found.percentile)} among the {whole(value=found.ranked)}"
        f" schools ranked on it that year: it did better than"
        f" {whole(value=found.beaten)} of them, and as well as"
        f" {whole(value=found.tied)} besides itself."
    )


def _school(*, view: Schools, picked: Picked) -> list[object]:
    found = ranks.in_year(
        schools=view.schools,
        urn=picked.urn,
        year=picked.year,
        measure=picked.measure,
        types=view.types,
    )
    school = ranks.listed(schools=view.schools, urn=picked.urn)
    path = ranks.school_path(
        schools=view.schools,
        by_area=view.areas_ranked,
        school=school,
        measure=picked.measure,
    )
    named = ranks.MEASURE_NAMES[picked.measure]
    own = view.schools.filter(pl.col("school_urn") == picked.urn).sort("year")
    return [
        mo.md(school_text(name=school.name, found=found, picked=picked)),
        yearly_lines(
            frame=path,
            series=ranks.path_series(school=school),
            measure=Measure(column="percentile", title="Percentile", unit=Unit.SHARE),
            titled=Titled(
                title=f"{named}: the school's percentile each year",
                subtitle=(
                    "Beside its council's median and its region's; each year by"
                    " the summer of its exams, 2026 for 2025/26"
                    + _if_provisional(view=view, years=path["year"])
                ),
            ),
        ),
        table_view(
            frame=_figures(own=own, measure=picked.measure),
            title="The school's figures each year"
            + _if_provisional(view=view, years=own["year"]),
            units={},
        ),
    ]


def _figures(*, own: pl.DataFrame, measure: Headline) -> pl.DataFrame:
    # The school's rows, written out, as a figure not published is shown as
    # a dash
    column = ranks.percentile_of(measure=measure)
    return pl.DataFrame(
        {
            "year": [ranks.year_label(year=year) for year in own["year"]],
            "pupils": [
                _or_dash(text=None if n is None else whole(value=n))
                for n in own["pupils"]
            ],
            ranks.MEASURE_NAMES[measure]: [
                _or_dash(
                    text=None
                    if value is None
                    else ranks.measure_text(measure=measure, value=value)
                )
                for value in own[measure]
            ],
            "percentile": [
                _or_dash(text=None if value is None else percent(value=value))
                for value in own[column]
            ],
        }
    )


def _or_dash(*, text: str | None) -> str:
    return NO_VALUE if text is None else text


def _areas(*, view: Schools, picked: Picked) -> list[object]:
    year = ranks.year_label(year=picked.year)
    named = ranks.MEASURE_NAMES[picked.measure]
    regions = ranks.regional_medians(
        by_area=view.areas_ranked, year=picked.year, measure=picked.measure
    )
    heading = "## Councils and regions\n\n"
    if regions.is_empty():
        return [mo.md(f"{heading}No school was ranked on {named} in {year}.")]
    text = heading + regions_text(regions=regions, named=named, year=year)
    region = ranks.listed(schools=view.schools, urn=picked.urn).region_code
    councils = ranks.council_medians(
        schools=view.schools,
        by_area=view.areas_ranked,
        year=picked.year,
        measure=picked.measure,
        region=region,
    )
    provisional = _if_provisional(view=view, years=(picked.year,))
    return [
        mo.md(text),
        *_map(
            view=view,
            regions=regions,
            title=f"{named} by region in {year}",
            provisional=provisional,
        ),
        table_view(
            frame=regions.select("region", "median", "schools"),
            title=f"{named} by region in {year}{provisional}",
            units={"median": Unit.SHARE, "schools": Unit.COUNT},
        ),
        table_view(
            frame=councils,
            title=f"{named} by council in {year}"
            + ("" if region is None else f", in {name_of(region=region)}")
            + provisional,
            units={"median": Unit.SHARE, "schools": Unit.COUNT},
        ),
    ]


def regions_text(*, regions: pl.DataFrame, named: str, year: str) -> str:
    # The highest and the lowest, of two regions or more
    ordered = regions.sort("median", "code", descending=[True, False])
    top, bottom = ordered.row(0, named=True), ordered.row(-1, named=True)
    if ordered.height == 1:
        return (
            f"The median percentile on {named} in {year} of the ranked schools"
            f" of {shown(text=top['region'])}, the one region with any:"
            f" {percent(value=top['median'])}."
        )
    return (
        f"The median percentile of each region's ranked schools on {named} in"
        f" {year}: highest in {shown(text=top['region'])}, at"
        f" {percent(value=top['median'])}, and lowest in"
        f" {shown(text=bottom['region'])}, at {percent(value=bottom['median'])}."
    )


def _map(
    *, view: Schools, regions: pl.DataFrame, title: str, provisional: str
) -> list[object]:
    if view.areas is None:
        return [
            mo.md(
                f"No map of the regions is drawn, as the snapshot holds no"
                f" {REGIONS} {OUTLINES} to outline them."
            )
        ]
    return [
        area_map(
            areas=view.areas,
            frame=regions,
            measure=Measure(
                column="median", title="Median percentile", unit=Unit.SHARE
            ),
            titled=Titled(
                title=title,
                subtitle=(
                    f"The median percentile of the region's ranked schools{provisional}"
                ),
            ),
        )
    ]


def persistence_text(*, view: Schools, measure: Headline, year: int) -> str:
    named = ranks.MEASURE_NAMES[measure]
    kept = ranks.persistence(schools=view.schools, measure=measure)
    heading = "## From one year to the next\n\n"
    if not kept:
        return (
            f"{heading}{named} is ranked in no two years running here, so no"
            " school's place on it can be followed from one year to the next."
        )
    lines = "\n".join(f"- {_kept(view=view, each=each)}" for each in kept)
    shown_pair = next((each for each in kept if each.after == year), kept[-1])
    return (
        f"{heading}A school followed by its number, through the years it was"
        f" ranked on {named} in both:\n\n{lines}\n\n"
        + transitions_table(view=view, measure=measure, pair=shown_pair)
    )


def _kept(*, view: Schools, each: ranks.Persistence) -> str:
    before = ranks.year_label(year=each.before)
    after = ranks.year_label(year=each.after)
    correlation = (
        ""
        if each.correlation is None
        else f" their percentiles correlated at {each.correlation:.2f}, and"
    )
    return (
        f"{before} to {after}: of {whole(value=each.schools)} schools,{correlation}"
        f" {percent(value=each.same_fifth)} stayed in the same fifth"
        f"{_if_provisional(view=view, years=(each.before, each.after))}."
    )


def transitions_table(
    *, view: Schools, measure: Headline, pair: ranks.Persistence
) -> str:
    shares = ranks.transitions(
        schools=view.schools, measure=measure, before=pair.before, after=pair.after
    )
    before = ranks.year_label(year=pair.before)
    after = ranks.year_label(year=pair.after)
    rows = [
        (
            row["fifth"],
            *(
                NO_VALUE if row[fifth] is None else percent(value=row[fifth])
                for fifth in ranks.FIFTHS
            ),
        )
        for row in shares.iter_rows(named=True)
    ]
    provisional = _if_provisional(view=view, years=(pair.before, pair.after))
    return (
        f"Where the schools of each fifth in {before} were in {after}"
        f"{provisional}:\n\n"
        + html_table(
            header=(
                f"Fifth in {before}",
                *(f"{fifth} in {after}" for fifth in ranks.FIFTHS),
            ),
            rows=rows,
        )
    )


def caveats_text(*, view: Schools, picked: Picked) -> str:
    said = [
        _held(view=view),
        *_missing(view=view),
        *_provisional(view=view),
        _unranked(view=view, picked=picked),
        SMALL,
        (
            "A school is followed by its unique reference number, which a"
            " school is given anew when it becomes an academy or changes as"
            " some do, so its years before start a path of their own."
        ),
    ]
    return "## Before comparing\n\n" + "\n".join(f"- {each}" for each in said)


def _held(*, view: Schools) -> str:
    years = sorted(view.schools["year"].unique())
    return (
        "Only the years the declared data set holds are here,"
        f" {ranks.year_label(year=years[0])} to {ranks.year_label(year=years[-1])}."
        " Earlier years are in no declared data set: the reforms of 2014 to"
        " the qualifications that count, Attainment 8 and Progress 8 as the"
        " headline measures from 2016, grades 9 to 1 from 2017, and the"
        " centre- and teacher-assessed grades of 2020 and 2021, of which no"
        " school's results were published, all came before them. Ranking each"
        " year within itself is what would let those years be set beside these."
    )


def _missing(*, view: Schools) -> list[str]:
    said = []
    for measure in Headline:
        years = ranks.years_without(schools=view.schools, measure=measure)
        if not years:
            continue
        listed = " and ".join(ranks.year_label(year=year) for year in years)
        said.append(f"No {ranks.MEASURE_NAMES[measure]} is published for {listed}.")
    if ranks.years_without(schools=view.schools, measure=Headline.PROGRESS8):
        said.append(_quoted(quote=NO_PROGRESS, source=RELEASE))
    return said


def _provisional(*, view: Schools) -> list[str]:
    years = ranks.provisional_years(schools=view.schools)
    if not years:
        return []
    return [
        f"{provisional_text(years=years)}. {_quoted(quote=REVISED, source=METHODOLOGY)}"
    ]


def _unranked(*, view: Schools, picked: Picked) -> str:
    year = ranks.year_label(year=picked.year)
    counts = ranks.sector_counts(schools=view.schools, year=picked.year)
    held = ranks.unranked_mainstream(
        schools=view.schools, year=picked.year, measure=picked.measure
    )
    said = (
        f"Of the schools of {year}, {whole(value=counts[Sector.SPECIAL])} special"
        f" and {whole(value=counts[Sector.INDEPENDENT])} independent schools are"
        f" listed but not ranked: {NOT_RANKED}."
    )
    if not ranks.ranked_count(
        schools=view.schools, year=picked.year, measure=picked.measure
    ):
        return said
    return (
        f"{said} {whole(value=held)} mainstream schools have no"
        f" {ranks.MEASURE_NAMES[picked.measure]} that year."
        f" {_quoted(quote=HELD_BACK, source=METHODOLOGY)}"
    )


def _quoted(*, quote: str, source: str) -> str:
    return (
        f'The DfE: "{shown(text=quote)}" (<a href="{html.escape(source)}">'
        f"{shown(text=source)}</a>)"
    )

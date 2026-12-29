from dataclasses import dataclass
from enum import StrEnum, auto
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
from fryer.ui.html import code, shown
from fryer.ui.published import Compared, compared
from fryer.ui.regions import REGION_NAMES, name_of, region_choices, year_options
from fryer.ui.snapshot import Published, Snapshot, newest_snapshot, published
from fryer.ui.written import count_of, percent, plural

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from fryer.core.declaration import Declaration, Table
    from fryer.run.output import AssetFreshness

TITLE = "# Street crime in England and Wales"
# The address's query names the view, so it can be bookmarked or sent
REGION, TYPE, YEAR = "region", "type", "year"
# What the page counts: crimes, and incidents of anti-social behaviour, which
# is no crime, so is not called one
CRIME, INCIDENT = "crime", "incident"
# Hird and Ruparel's study of the seasons in recorded crime for the Home
# Office, Online Report 02/07, which measured them with X11ARIMA on five
# years of months; quoted for what it says of some types' seasons alone, as
# the page's measure is a simpler one
SEASONS = (
    "https://popcenter.asu.edu/sites/g/files/litvpz3631/files/problems/"
    "bicycle_theft/PDFs/Hird_Ruparel_2007.pdf"
)
MONTH_LENGTHS = (
    "the seasonal peaks and troughs could simply be due to the varying number"
    " of days in months"
)


@dataclass(frozen=True, kw_only=True)
class Words:
    # police.uk's words for each label of a type of crime and of a force
    types: dict[str, str]
    forces: dict[str, str]


@dataclass(frozen=True, kw_only=True)
class CountedAs:
    # What the type picked counts, as text says it: crimes, or incidents of
    # anti-social behaviour, and after them the type, if one is picked
    noun: str
    of_type: str


# Every crime, anti-social behaviour left out
EVERY_CRIME = CountedAs(noun=CRIME, of_type="")


class Coverage(StrEnum):
    # How much of a year is held here: all twelve months; the months
    # police.uk has published so far of the newest, a month at a time; or
    # some months of an older one, as 2013 holds only December, the first
    # key's, though each archive holds the 36 months to it, as a key reads
    # its own month alone
    WHOLE = auto()
    SO_FAR = auto()
    IN_PART = auto()


# The months of the year picked, as its text says them
COVERAGE_WORDS: Mapping[Coverage, str] = {
    Coverage.WHOLE: "published",
    Coverage.SO_FAR: "published so far",
    Coverage.IN_PART: "read here",
}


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
    held = by_region.frame.select(pl.col("region_code").unique()).collect()
    words = words_of(datasets=datasets)
    return StreetCrime(
        snapshot=snapshot,
        by_region=by_region,
        by_lsoa=by_lsoa,
        by_outcome=by_outcome,
        declarations=tuple(shown_with.values()),
        freshness=freshness(exported=found),
        compared=compared(exported=found, snapshot=snapshot, declarations=declarations),
        types=words.types,
        forces=words.forces,
        regions=region_choices(regions=held["region_code"]),
        years=years_offered(
            by_region=by_region, by_lsoa=by_lsoa, by_outcome=by_outcome
        ),
        outlines=outlines,
        areas=None
        if outlines is None
        else areas_of(root=root, boundaries=outlines, key=OUTLINES),
    )


def years_offered(
    *, by_region: Published, by_lsoa: Published, by_outcome: Published
) -> tuple[str, ...]:
    # Every year any aggregate publishes a key of, so a year whose key of one
    # a check holds is offered, and the page says what it lacks
    return year_options(
        years={
            int(key)
            for aggregate in (by_region, by_lsoa, by_outcome)
            for key in aggregate.keys
        }
    )


def words_of(*, datasets: Path) -> Words:
    # From the base table's declaration, which maps police.uk's words to the
    # labels
    table = table_of(
        declaration=load_declaration(path=datasets / f"{crime.STREET_CRIME}.toml")
    )
    return Words(
        types=_words(table=table, column="crime_type"),
        forces=_words(table=table, column="reported_by"),
    )


def _words(*, table: Table, column: str) -> dict[str, str]:
    return {label: word for word, label in (table.columns[column].map or {}).items()}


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
    counted: CountedAs
    # The months of the year the crimes are counted from, those its key of
    # derived.street_crime_by_region was built from; None where that key is
    # not published. And whether it is the newest year, which police.uk may
    # still be publishing
    months: int | None
    newest: bool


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
    picked_year = int(year.value)
    picked = Picked(
        region=region.value,
        crime_type=crime_type.value,
        year=picked_year,
        region_name=name_of(region=region.value),
        type_name=type_name,
        counted=counted_as(crime_type=crime_type.value, type_name=type_name),
        months=months_built(published=street.by_region, year=picked_year),
        # The years are newest first
        newest=picked_year == int(street.years[0]),
    )
    return mo.vstack(
        [
            mo.md(TITLE),
            mo.hstack([region, crime_type, year], justify="start"),
            *_shown(street=street, picked=picked),
        ]
    )


def months_built(*, published: Published, year: int) -> int | None:
    # The months of the year an aggregate's key of it was built from, by the
    # ledger, so a key readers see an older version of, as a check holds the
    # newest, is said by its own; None where no key of the year is published
    inputs = published.built_from.get(str(year))
    return None if inputs is None else len(inputs.get(crime.STREET_CRIME, ()))


def not_published(*, asset: str, year: int) -> str:
    # Said where the page would draw an aggregate's year, so a key a check
    # holds, or one not built yet, is not read as a year with none in it
    return (
        f"Key {year} of {code(text=asset)} is not published here, as a check may"
        " hold it, so nothing of it is shown."
    )


def coverage_of(*, months: int, newest: bool) -> Coverage:
    if months >= crime.YEAR_OF_MONTHS:
        return Coverage.WHOLE
    return Coverage.SO_FAR if newest else Coverage.IN_PART


def shortfall(*, year: int, months: int, newest: bool) -> str | None:
    # What a year short of months lacks, said wherever the page draws it;
    # None of a whole year
    coverage = coverage_of(months=months, newest=newest)
    if coverage == Coverage.WHOLE:
        return None
    held = count_of(value=months, noun="month")
    if coverage == Coverage.SO_FAR:
        return f"{year} holds only the {held} police.uk has published so far"
    return (
        f"{year} holds only the {held} of it read here, though police.uk"
        " publishes the whole year"
    )


def _after(*, picked: Picked, asset: str, months: int) -> str:
    # After a subtitle of the year picked, drawn from an aggregate whose key
    # of it was built from months of it. Where those are not the months the
    # crimes above are counted from, as when a check holds the newest
    # version of one aggregate, it says which months each was built from
    if picked.months is not None and months != picked.months:
        return (
            f"; from the {count_of(value=months, noun='month')} of {picked.year}"
            f" key {picked.year} of {asset} was built from, not the"
            f" {picked.months} of {crime.BY_REGION}'s"
        )
    short = shortfall(year=picked.year, months=months, newest=picked.newest)
    return "" if short is None else f"; {short}"


def counted_as(*, crime_type: str, type_name: str) -> CountedAs:
    # Anti-social behaviour is no crime, so its incidents are not called so
    if crime_type == crime.ALL_CRIMES:
        return EVERY_CRIME
    noun = INCIDENT if crime_type == crime.ASB else CRIME
    return CountedAs(noun=noun, of_type=f" of {type_name.lower()}")


def many(*, counted: CountedAs) -> str:
    # As text says them, the type shown as HTML, as police.uk's words name it
    return f"{plural(noun=counted.noun)}{shown(text=counted.of_type)}"


def number_of(*, value: int, counted: CountedAs) -> str:
    return f"{count_of(value=value, noun=counted.noun)}{shown(text=counted.of_type)}"


def counted_measure(*, counted: CountedAs) -> Measure:
    # The crimes of a chart, or the incidents, named as the type picked counts
    return Measure(
        column="crimes", title=plural(noun=counted.noun).capitalize(), unit=Unit.COUNT
    )


def per_day_measure(*, counted: CountedAs) -> Measure:
    return Measure(
        column="per_day",
        title=f"{plural(noun=counted.noun).capitalize()} a day",
        unit=Unit.COUNT,
    )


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
    if picked.months is None:
        return f"{heading}{not_published(asset=crime.BY_REGION, year=picked.year)}"
    if numbers is None:
        return (
            f"{heading}No {many(counted=picked.counted)} in {picked.year} are"
            " published here."
        )
    months = count_of(value=numbers.months, noun="month")
    forces = count_of(value=numbers.forces, noun="force")
    held = COVERAGE_WORDS[coverage_of(months=picked.months, newest=picked.newest)]
    counted = _counted(numbers=numbers, picked=picked, types=types)
    return (
        f"{heading}In the {months} of {picked.year} {held}, {forces} recorded"
        f" {counted} {_against(numbers=numbers)}"
    )


def _counted(
    *, numbers: crime.YearInNumbers, picked: Picked, types: dict[str, str]
) -> str:
    asb = (
        f"{count_of(value=numbers.asb, noun=INCIDENT)} of anti-social behaviour,"
        " which police.uk lists with crimes, though none is one."
    )
    if picked.crime_type == crime.ASB:
        return asb
    crimes = number_of(value=numbers.crimes, counted=picked.counted)
    if picked.crime_type != crime.ALL_CRIMES or numbers.commonest is None:
        return (
            f"{crimes}, {percent(value=numbers.crimes / numbers.every)} of every"
            f" crime there, and beside them {asb}"
        )
    commonest = shown(text=types[numbers.commonest.crime_type].lower())
    return (
        f"{crimes}, the commonest {commonest},"
        f" {percent(value=numbers.commonest.share)} of them, and beside them {asb}"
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
    months = count_of(value=numbers.months_compared, noun="month")
    # Said plainly where the years share fewer than twelve, so a part is not
    # read as a whole year
    held = (
        ""
        if numbers.months_compared == crime.YEAR_OF_MONTHS
        else ", all both years hold here"
    )
    forces = count_of(value=numbers.forces_compared, noun="force")
    return (
        f"Against the same {months} of {before}{held}, of the {forces} that"
        f" supplied every month compared in both years, they {moved}."
    )


def _across_regions(*, street: StreetCrime, picked: Picked) -> list[object]:
    # Nothing where the year text says the key is not published
    if picked.months is None:
        return []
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
            measure=counted_measure(counted=picked.counted),
            titled=Titled(
                title=title,
                subtitle=(
                    f"{plural(noun=picked.counted.noun).capitalize()}, not rates,"
                    " as no population is declared here; Wales, not outlined, is"
                    " in the table"
                    + _after(picked=picked, asset=crime.BY_REGION, months=picked.months)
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
            measure=counted_measure(counted=EVERY_CRIME),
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
            measure=per_day_measure(counted=picked.counted),
            titled=Titled(
                title=f"{picked.type_name}, a day, and the trend",
                subtitle=(
                    f"In {picked.region_name}, each month's"
                    f" {plural(noun=picked.counted.noun)} a day, so a short month"
                    " is not a quiet one, and their centred average over the"
                    " twelve months about it"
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
    counted = plural(noun=picked.counted.noun)
    method = (
        f"Each month's {counted} a day are divided by the trend through them,"
        " the centred average of the twelve months about it, and each calendar"
        " month's ratios are summed up by their median: a simpler measure than"
        " the X11ARIMA adjustment of Hird and Ruparel's"
        f' <a href="{SEASONS}">study of the seasons in recorded crime</a>, made'
        " on five years of months. A day is counted, not a month, as that study"
        f" said of some types that &#8220;{MONTH_LENGTHS}&#8221;."
    )
    if factors is None:
        return [
            mo.md(
                f"## The seasons\n\n{method} The trend needs a year about each"
                " month, so a season needs two years of months, which are not"
                " published here yet."
            )
        ]
    rests_on = years_text(factors=factors)
    # The first in the year of months as far above or below
    high = factors.sort("above", descending=True, maintain_order=True).row(
        0, named=True
    )
    low = factors.sort("above", maintain_order=True).row(0, named=True)
    return [
        mo.md(
            f"## The seasons\n\n{method} Each month here rests on {rests_on}."
            f" {shown(text=picked.type_name)} in {shown(text=picked.region_name)}"
            f" is most above the trend in {high['category']}, by"
            f" {percent(value=high['above'])}, and most below it in"
            f" {low['category']}, by {percent(value=-low['above'])}."
        ),
        category_bars(
            frame=factors.with_columns(series=pl.lit("Against the trend")),
            category="Month",
            series=("Against the trend",),
            measure=Measure(column="above", title="Against the trend", unit=Unit.SHARE),
            titled=Titled(
                title=f"{picked.type_name} against the trend, by month",
                subtitle=(
                    f"In {picked.region_name}, each month's ratio to the trend in"
                    f" {rests_on}, scaled so the twelve months average the trend"
                ),
            ),
        ),
        table_view(
            frame=factors,
            title="Against the trend, by month",
            units={"above": Unit.SHARE, "years": Unit.COUNT},
        ),
    ]


def years_text(*, factors: pl.DataFrame) -> str:
    # How many years each calendar month's factor is of, as a median of one
    # year is that year's ratio alone, which a month a force did not supply
    # moves as far as it reads low
    fewest, most = factors.select(
        fewest=pl.col("years").min(), most=pl.col("years").max()
    ).row(0)
    if most == 1:
        return "the one year it has a trend in"
    years = (
        count_of(value=most, noun="year")
        if fewest == most
        else f"{fewest} to {most} years"
    )
    return f"the median of the {years} it has a trend in"


def _by_force(*, street: StreetCrime, picked: Picked) -> list[object]:
    if picked.months is None:
        return [
            mo.md(
                "## Forces\n\n" + not_published(asset=crime.BY_REGION, year=picked.year)
            )
        ]
    forces = crime.force_counts(
        by_region=street.by_region.frame,
        region=picked.region,
        year=picked.year,
        crime_type=picked.crime_type,
        forces=street.forces,
    )
    short = forces.frame.filter(pl.col("months") < forces.months).height
    named = shown(text=picked.region_name)
    measure = counted_measure(counted=picked.counted)
    return [
        mo.md(
            f"## Forces\n\n{count_of(value=forces.frame.height, noun='force')}"
            f" recorded crimes or anti-social behaviour in {named} in"
            f" {picked.year}, each placed by its LSOA; {short} of them supplied"
            f" fewer than the {count_of(value=forces.months, noun='month')} the"
            " year holds there, as the table shows."
        ),
        category_bars(
            frame=forces.frame.with_columns(series=pl.lit(measure.title)),
            category="Force",
            series=(measure.title,),
            measure=measure,
            titled=Titled(
                title=f"{picked.type_name} by force in {picked.year}",
                subtitle=(
                    f"In {picked.region_name}, by the force that recorded them"
                    + _after(picked=picked, asset=crime.BY_REGION, months=picked.months)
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
    months = months_built(published=street.by_lsoa, year=picked.year)
    if months is None:
        return [
            mo.md(
                "## Where crime concentrates\n\n"
                + not_published(asset=crime.BY_LSOA, year=picked.year)
            )
        ]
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
                    + _after(picked=picked, asset=crime.BY_LSOA, months=months)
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
    named = many(counted=picked.counted)
    areas = (
        f"Of the {count_of(value=held.lsoas, noun='LSOA')} where anything was"
        f" recorded in {shown(text=picked.region_name)} in {picked.year},"
    )
    if of_type is None:
        return f"{areas} none had any {named}."
    return (
        f"{areas} half the {named} were in {percent(value=of_type.half)} of them,"
        f" and the hundredth of them holding the most held"
        f" {percent(value=of_type.top)}."
    )


def unsplit_note(*, outcomes: crime.Outcomes) -> str:
    # After the outcomes' subtitle of a year with crimes of police.uk's
    # wording to March 2014, so Other's meaning does not seem to change
    if not outcomes.unsplit:
        return ""
    return (
        f"; Other holds {count_of(value=outcomes.unsplit, noun='crime')} of"
        f" \u201c{crime.NO_FURTHER_ACTION}\u201d, police.uk's wording to March"
        " 2014, most of which it later split out as \u201cInvestigation"
        " complete; no suspect identified\u201d"
    )


def _outcomes(*, street: StreetCrime, picked: Picked) -> list[object]:
    about = (
        "## Outcomes as first published\n\nEach crime's outcome as police.uk"
        " first published its month, a month or so after it; later months"
        " update it, which no key reads."
    )
    months = months_built(published=street.by_outcome, year=picked.year)
    if months is None:
        return [
            mo.md(f"{about} {not_published(asset=crime.BY_OUTCOME, year=picked.year)}")
        ]
    found = crime.outcomes(
        by_outcome=street.by_outcome.frame,
        region=picked.region,
        year=picked.year,
        crime_type=picked.crime_type,
        types=street.types,
    )
    if found.crimes:
        said = (
            f" Of the {number_of(value=found.crimes, counted=picked.counted)} with"
            " one,"
            f" {percent(value=found.shares.get(crime.UNDER_INVESTIGATION, 0))}"
            " were still under investigation, and"
            f" {percent(value=found.shares.get(crime.CHARGED, 0))} charged or at"
            " court."
        )
    else:
        said = f" None of the {many(counted=picked.counted)} has an outcome here."
    return [
        mo.md(
            f"{about} Anti-social behaviour has none, nor do British Transport"
            f" Police's crimes.{said}"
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
                    + _after(picked=picked, asset=crime.BY_OUTCOME, months=months)
                    + unsplit_note(outcomes=found)
                ),
            ),
        ),
        table_view(
            frame=found.frame,
            title=f"Outcomes in {picked.year}",
            units={"share": Unit.SHARE, "crimes": Unit.COUNT},
        ),
    ]

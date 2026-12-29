from dataclasses import dataclass
from typing import TYPE_CHECKING

import marimo as mo
import polars as pl

from fryer.core.load import load_declaration
from fryer.run.status import freshness
from fryer.store.exported import exported
from fryer.ui import world as w
from fryer.ui.charts import (
    AxisScale,
    Measure,
    Reference,
    Titled,
    Unit,
    ranked_bars,
    scatter,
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
from fryer.ui.written import count_of, percent, tenths, times, whole

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import Declaration
    from fryer.run.output import AssetFreshness

TITLE = "# Development and health around the world"
# The address's query names the view, so it can be bookmarked or sent
PLACE, YEAR = "place", "year"
ASSETS = (w.DEVELOPMENT, w.HEALTH, w.EMISSIONS)
NO_MAP = (
    "No map of the world is drawn, as no declared asset outlines its"
    " countries; one would need a declaration of their boundaries. The charts"
    " rank them instead."
)
GDP_PER_HEAD = Measure(
    column="gdp_per_head", title="GDP per head, international $", unit=Unit.COUNT
)
LIFE = Measure(
    column="life_expectancy", title="Life expectancy, years", unit=Unit.TENTHS
)
PEOPLE = Measure(column="population", title="People", unit=Unit.COUNT)


@dataclass(frozen=True, kw_only=True)
class World:
    # What the dashboard reads, once a session: the three panels as readers
    # see them, and the figures they are checked against; and the places and
    # years they hold, to be picked from
    snapshot: Snapshot
    development: Published
    health: Published
    emissions: Published
    declarations: tuple[Declaration, ...]
    freshness: tuple[AssetFreshness, ...]
    compared: tuple[Compared, ...]
    places: dict[str, str]
    years: tuple[str, ...]


def world(*, root: Path, datasets: Path) -> World | None:
    # None until every panel is published
    found = exported(root=root)
    snapshot = newest_snapshot(exported=found)
    if snapshot is None:
        return None
    read = [
        published(root=root, exported=found, snapshot=snapshot, asset=asset)
        for asset in ASSETS
    ]
    development, health, emissions = read
    if development is None or health is None or emissions is None:
        return None
    declarations = {
        asset: load_declaration(path=datasets / f"{asset}.toml") for asset in ASSETS
    }
    return World(
        snapshot=snapshot,
        development=development,
        health=health,
        emissions=emissions,
        declarations=tuple(declarations.values()),
        freshness=freshness(exported=found),
        compared=compared(exported=found, snapshot=snapshot, declarations=declarations),
        places=w.places(development=development.frame),
        years=tuple(str(year) for year in w.years(development=development.frame)),
    )


def place_picker(*, world: World | None, params: Params) -> mo.ui.dropdown | None:
    # A picker of its own, as marimo runs again what reads an element only
    # where a cell names it
    if world is None:
        return None
    return picker(label="Place", options=world.places, params=params, name=PLACE)


def year_picker(*, world: World | None, params: Params) -> mo.ui.dropdown | None:
    if world is None or not world.years:
        return None
    options = {year: year for year in world.years}
    return picker(label="Year", options=options, params=params, name=YEAR)


def world_page(
    *,
    world: World | None,
    place: mo.ui.dropdown | None,
    year: mo.ui.dropdown | None,
) -> mo.Html:
    if world is None or place is None or year is None:
        return mo.md(
            f"{TITLE}\n\nNo world panels are published yet: they need"
            f" {', '.join(ASSETS)}, with a year of both life expectancy and GDP."
        )
    code = place.value
    named = w.name_of(places=world.places, code=code)
    return mo.vstack(
        [
            mo.md(TITLE),
            mo.hstack([place, year], justify="start"),
            mo.md(
                version_text(
                    snapshot=world.snapshot,
                    freshness=world.freshness,
                    published=(world.development, world.health, world.emissions),
                )
            ),
            mo.md(
                numbers_text(
                    numbers=w.in_numbers(
                        development=world.development.frame,
                        place=code,
                        year=int(year.value),
                        named=named,
                    )
                )
            ),
            *_curve(world=world, place=code, year=int(year.value)),
            *_spread(world=world),
            *_children(world=world, place=code, named=named),
            *_ill_health(world=world, place=code, named=named),
            *_decoupling(world=world),
            mo.md(NO_MAP),
            mo.md(checked_section(compared=world.compared)),
            mo.md(
                "## Licence and attribution\n\n"
                + licence_text(declarations=world.declarations)
            ),
        ]
    )


def numbers_text(*, numbers: w.InNumbers) -> str:
    said = [
        f"life expectancy at birth was {tenths(value=numbers.life_expectancy)} years"
        if numbers.life_expectancy is not None
        else None,
        f"GDP per head was {whole(value=round(numbers.gdp_per_head))}"
        " international dollars"
        if numbers.gdp_per_head is not None
        else None,
        f"the fertility rate was {tenths(value=numbers.fertility_rate)} births"
        " per woman at that year's rates"
        if numbers.fertility_rate is not None
        else None,
        f"{percent(value=numbers.electricity_access / 100)} had electricity"
        if numbers.electricity_access is not None
        else None,
    ]
    kept = [each for each in said if each is not None]
    heading = f"## {shown(text=numbers.name)} in {numbers.year}\n\n"
    text = (
        f"In {numbers.year}, {', '.join(kept)}."
        if kept
        else f"No figure of {numbers.year} is published here."
    )
    if numbers.extreme_poverty is not None:
        text += (
            f" {percent(value=numbers.extreme_poverty / 100)} lived on less than"
            f" $3 a day in {numbers.poverty_year}, the newest survey to the year."
        )
    return heading + text


def short_text(*, short: w.Short) -> str:
    # What the newest year lacks while it is short, saying only how many
    # countries have its figures, as a country may be late or may have
    # stopped reporting
    return (
        f"figures for {short.year} are given for only"
        f" {count_of(value=short.countries, noun='country')}, against"
        f" {whole(value=short.before)} for {short.year - 1}"
    )


def _curve(*, world: World, place: str, year: int) -> list[object]:
    curve = w.preston(development=world.development.frame, year=year, place=place)
    fit = w.fit(curve=curve)
    # Of the year picked, if it is the newest and short
    short = w.short_of(rows=w.curve_rows(development=world.development.frame))
    lacking = None if short is None or short.year != year else short_text(short=short)
    said = (
        "Too few countries have both figures this year to fit a curve."
        if fit is None
        else (
            f"Across the {fit.countries} countries with both figures in {year},"
            f" each doubling of GDP per head went with"
            f" {tenths(value=fit.per_doubling)} more years of life, and income"
            f" accounts for {percent(value=fit.r_squared)} of the spread in life"
            " expectancy, fitting the curve as a line in the logarithm of income."
            " Of countries of a million people or more, furthest below the curve"
            f" were {', '.join(shown(text=name) for name in fit.below)}."
        )
    ) + ("" if lacking is None else f" {_sentence(text=lacking)}.")
    # Every other country first, so the one picked is drawn over them
    picked = sorted(set(curve["group"]) - {w.COUNTRIES})
    return [
        mo.md(
            "## Health and wealth\n\nSamuel Preston drew life expectancy"
            " against income and found it rising steeply among the poorest"
            f" countries and flattening among the richest. {said}"
        ),
        scatter(
            frame=curve,
            x=GDP_PER_HEAD,
            x_scale=AxisScale.LOG,
            y=LIFE,
            size=PEOPLE,
            groups=[w.COUNTRIES, *picked],
            titled=Titled(
                title=f"Life expectancy against GDP per head in {year}",
                subtitle=(
                    "Each country, sized by its people; income on a scale of"
                    " its logarithm, at the purchasing power of the year"
                    + ("" if lacking is None else f"; {lacking}")
                ),
            ),
        ),
        table_view(
            frame=curve.select("name", "gdp_per_head", "life_expectancy", "population"),
            title=f"Life expectancy and GDP per head in {year}",
            units={
                "gdp_per_head": Unit.COUNT,
                "life_expectancy": Unit.TENTHS,
                "population": Unit.COUNT,
            },
        ),
    ]


def _spread(*, world: World) -> list[object]:
    income = w.spread(development=world.development.frame)
    spread = income.frame
    said = " ".join(spread_text(ends=ends) for ends in w.spread_ends(frame=spread)) + (
        ""
        if income.short is None
        else (
            f" {_sentence(text=short_text(short=income.short))}, so"
            f" {income.short.year} is left out."
        )
    )
    return [
        mo.md(
            "## Are incomes converging?\n\nCounting each country once, a few"
            " small rich ones weigh as much as the most populous poor ones;"
            f" counting each person, they weigh as many people as they hold. {said}"
        ),
        yearly_lines(
            frame=spread,
            series=["Countries", "People"],
            measure=Measure(column="ratio", title="Times as much", unit=Unit.TENTHS),
            titled=Titled(
                title="How far apart incomes are",
                subtitle=(
                    "GDP per head at the top tenth over that at the bottom tenth,"
                    " of countries, and of people by their country's"
                ),
            ),
        ),
        table_view(
            frame=spread,
            title="How far apart incomes are",
            units={"ratio": Unit.TENTHS},
        ),
    ]


def spread_text(*, ends: w.SpreadEnds) -> str:
    # Compared where the first year and the last are two
    said = (
        f"Counting {ends.series.lower()}, the top tenth's GDP per head was"
        f" {times(value=ends.first)} the bottom tenth's in {ends.first_year}"
    )
    if ends.last_year == ends.first_year:
        return f"{said}."
    narrowed = "narrowed" if ends.last < ends.first else "did not narrow"
    return (
        f"{said} and {times(value=ends.last)} in {ends.last_year}: the gap {narrowed}."
    )


def _children(*, world: World, place: str, named: str) -> list[object]:
    rates = w.under_five_over_time(health=world.health.frame, place=place, named=named)
    counted = w.counted_under_five(health=world.health.frame)
    year = None if counted is None else counted.year
    progress = (
        None if year is None else w.progress(health=world.health.frame, year=year)
    )
    said = ("" if progress is None else progress_text(progress=progress)) + (
        ""
        if counted is None or counted.short is None
        else (
            f" {_sentence(text=short_text(short=counted.short))}, so"
            f" {counted.year} is the newest year counted and ranked."
        )
    )
    measure = Measure(
        column="rate", title="Deaths per 1,000 live births", unit=Unit.TENTHS
    )
    charts: list[object] = [
        mo.md(
            "## Child mortality and the 2030 target\n\nThe world's goals for"
            " 2030 ask every country to bring the deaths of children before"
            f" their fifth birthday to {w.UNDER_FIVE_TARGET} per 1,000 live"
            f" births or fewer.{said}"
        ),
        yearly_lines(
            frame=rates,
            series=w.mortality_series(rates=rates, named=named),
            measure=measure,
            titled=Titled(
                title="Deaths before the age of five",
                subtitle=(
                    f"Per 1,000 live births, both sexes, from"
                    f" {w.CHILD_MORTALITY_SINCE}, with the target for"
                    f" {w.TARGET_YEAR}"
                ),
            ),
        ),
        table_view(
            frame=rates,
            title="Deaths before the age of five",
            units={"rate": Unit.TENTHS},
        ),
    ]
    if year is None:
        return charts
    furthest = w.furthest_from_target(
        health=world.health.frame, places=world.places, year=year
    )
    return [
        *charts,
        ranked_bars(
            frame=furthest,
            measure=measure,
            reference=Reference(
                value=w.UNDER_FIVE_TARGET, label=f"Target for {w.TARGET_YEAR}"
            ),
            titled=Titled(
                title=f"Furthest from the target in {year}",
                subtitle=f"The {w.RANKED} countries with the most deaths before five",
            ),
        ),
        table_view(
            frame=furthest,
            title=f"Furthest from the target in {year}",
            units={"rate": Unit.TENTHS},
        ),
    ]


def progress_text(*, progress: w.Progress) -> str:
    said = (
        f" In {progress.year}, {whole(value=progress.met)} of the"
        f" {whole(value=progress.countries)} countries WHO gives a rate for"
        f" were at or below it. The world's rate,"
        f" {tenths(value=progress.world)} per 1,000, fell by"
        f" {percent(value=progress.fallen)} a year from {w.GOALS_BEGAN}"
    )
    if progress.needed is None:
        return f"{said}."
    return (
        f"{said}; to reach the target by {w.TARGET_YEAR} it would have to fall"
        f" by {percent(value=progress.needed)} a year."
    )


def _ill_health(*, world: World, place: str, named: str) -> list[object]:
    ill = w.ill_health(health=world.health.frame, place=place)
    if ill.is_empty():
        return [
            mo.md(
                f"## Years in ill health\n\nWHO gives no healthy life expectancy"
                f" for {shown(text=named)}."
            )
        ]
    newest = ill.filter(pl.col("year") == ill["year"].max())
    years = dict(zip(newest["series"], newest["years"], strict=True))
    year = newest["year"][0]
    said = ", ".join(
        f"{sex.lower()} {tenths(value=years[sex])}"
        for sex in w.SEXES.values()
        if sex in years
    )
    return [
        mo.md(
            "## Years in ill health\n\nLife expectancy less healthy life"
            " expectancy is the years a newborn would live in less than full"
            f" health. The years of {shown(text=named)} in {year}: {said}."
        ),
        yearly_lines(
            frame=ill,
            series=[sex for sex in w.SEXES.values() if sex in set(ill["series"])],
            measure=Measure(column="years", title="Years", unit=Unit.TENTHS),
            titled=Titled(
                title=f"Years in ill health in {named}",
                subtitle="Life expectancy at birth less healthy life expectancy",
            ),
        ),
        table_view(
            frame=ill,
            title=f"Years in ill health in {shown(text=named)}",
            units={
                "years": Unit.TENTHS,
                "life_expectancy": Unit.TENTHS,
                "healthy_life_expectancy": Unit.TENTHS,
            },
        ),
    ]


def _decoupling(*, world: World) -> list[object]:
    changed, decoupled = w.decoupling(emissions=world.emissions.frame)
    if decoupled is None or changed.is_empty():
        return [
            mo.md(
                "## Growth and emissions\n\nNo country here has both GDP and"
                f" emissions {w.DECOUPLING_YEARS} years apart."
            )
        ]
    change = Unit.SHARE
    return [
        mo.md(
            "## Growth and emissions\n\nA country decouples when its economy"
            " grows while its emissions fall. From"
            f" {decoupled.first} to {decoupled.last}, {whole(value=decoupled.produced)}"
            f" of {whole(value=decoupled.countries)} countries of a million"
            " people or more grew their GDP while the CO2 they produced fell;"
            f" counting what they consumed, wherever it was made,"
            f" {whole(value=decoupled.consumed)} of the"
            f" {whole(value=decoupled.consumed_of)} with that figure did."
        ),
        scatter(
            frame=changed,
            x=Measure(column="gdp_change", title="Change in GDP", unit=change),
            x_scale=AxisScale.LINEAR,
            y=Measure(column="co2_change", title="Change in CO2 produced", unit=change),
            size=PEOPLE,
            groups=[w.BOTH_UP, w.OTHER, w.DECOUPLED],
            titled=Titled(
                title=f"GDP and emissions, {decoupled.first} to {decoupled.last}",
                subtitle=(
                    "Each country of a million people or more, sized by its"
                    " people; GDP at constant prices, fossil CO2 as produced"
                ),
            ),
        ),
        table_view(
            frame=changed.select(
                "name", "group", "gdp_change", "co2_change", "consumed_change"
            ),
            title=f"GDP and emissions, {decoupled.first} to {decoupled.last}",
            units={
                "gdp_change": change,
                "co2_change": change,
                "consumed_change": change,
            },
        ),
    ]


def _sentence(*, text: str) -> str:
    # Begun with a capital, as a clause said on its own
    return text[:1].upper() + text[1:]

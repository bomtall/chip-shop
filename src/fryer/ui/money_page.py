from dataclasses import dataclass
from typing import TYPE_CHECKING

import marimo as mo
import polars as pl

from fryer.core.load import load_declaration
from fryer.run.status import freshness
from fryer.store.exported import exported
from fryer.ui import money as m
from fryer.ui.charts import (
    QUARTER,
    Measure,
    Reference,
    Titled,
    Unit,
    monthly_lines,
    ranked_bars,
    small_multiples,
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
from fryer.ui.written import percent, tenths, whole

if TYPE_CHECKING:
    from datetime import date
    from pathlib import Path

    from fryer.core.declaration import Declaration
    from fryer.run.output import AssetFreshness

TITLE = "# Money, prices and property"
# The address's query names the view, so it can be bookmarked or sent
ECONOMY, MEMBER = "economy", "member"
ASSETS = (m.RATES, m.PROPERTY, m.EUROPE)
RATE = Measure(column="rate", title="Per cent a year", unit=Unit.SHARE)
MONTH_WRITTEN = "%B %Y"


@dataclass(frozen=True, kw_only=True)
class Money:
    # What the dashboard reads, once a session: the three panels as readers
    # see them, and the figures they are checked against; and the economies
    # and members they hold, to be picked from
    snapshot: Snapshot
    rates: Published
    property_: Published
    europe: Published
    declarations: tuple[Declaration, ...]
    freshness: tuple[AssetFreshness, ...]
    compared: tuple[Compared, ...]
    economies: dict[str, str]
    members: dict[str, str]


def money(*, root: Path, datasets: Path) -> Money | None:
    # None until every panel is published
    found = exported(root=root)
    snapshot = newest_snapshot(exported=found)
    if snapshot is None:
        return None
    rates, property_, europe = (
        published(root=root, exported=found, snapshot=snapshot, asset=asset)
        for asset in ASSETS
    )
    if rates is None or property_ is None or europe is None:
        return None
    declarations = {
        asset: load_declaration(path=datasets / f"{asset}.toml") for asset in ASSETS
    }
    return Money(
        snapshot=snapshot,
        rates=rates,
        property_=property_,
        europe=europe,
        declarations=tuple(declarations.values()),
        freshness=freshness(exported=found),
        compared=compared(exported=found, snapshot=snapshot, declarations=declarations),
        economies=m.economies(rates=rates.frame),
        members=m.members(europe=europe.frame),
    )


def economy_picker(*, money: Money | None, params: Params) -> mo.ui.dropdown | None:
    # A picker of its own, as marimo runs again what reads an element only
    # where a cell names it
    if money is None or not money.economies:
        return None
    return picker(label="Economy", options=money.economies, params=params, name=ECONOMY)


def member_picker(*, money: Money | None, params: Params) -> mo.ui.dropdown | None:
    if money is None or not money.members:
        return None
    return picker(label="EU member", options=money.members, params=params, name=MEMBER)


def money_page(
    *,
    money: Money | None,
    economy: mo.ui.dropdown | None,
    member: mo.ui.dropdown | None,
) -> mo.Html:
    if money is None or economy is None or member is None:
        return mo.md(
            f"{TITLE}\n\nNo panels of money are published yet: they need"
            f" {', '.join(ASSETS)}, with a real rate since"
            f" {m.CYCLE_FROM.year} and an EU member."
        )
    return mo.vstack(
        [
            mo.md(TITLE),
            mo.hstack([economy, member], justify="start"),
            mo.md(
                version_text(
                    snapshot=money.snapshot,
                    freshness=money.freshness,
                    published=(money.rates, money.property_, money.europe),
                )
            ),
            *_rates(money=money, code=economy.value),
            *_ranked_rates(money=money),
            *_property(money=money, code=economy.value),
            *_credit(money=money),
            *_europe(money=money, geo=member.value),
            mo.md(checked_section(compared=money.compared)),
            mo.md(
                "## Licence and attribution\n\n"
                + licence_text(declarations=money.declarations)
            ),
        ]
    )


def _month(*, when: date) -> str:
    return when.strftime(MONTH_WRITTEN)


def _quarter(*, when: date) -> str:
    return f"Q{(when.month - 1) // 3 + 1} {when.year}"


def cycle_text(*, cycle: m.Cycle) -> str:
    named = shown(text=cycle.name)
    if cycle.first_rise is None:
        said = (
            f"The policy rate of {named} has not risen above its low since"
            f" {m.CYCLE_FROM.year}, {tenths(value=cycle.low)}%."
        )
    else:
        said = (
            f"The policy rate of {named} first rose from {tenths(value=cycle.low)}%"
            f" in {_month(when=cycle.first_rise)} and peaked at"
            f" {tenths(value=cycle.peak)}% in {_month(when=cycle.peak_month)}."
        )
    if cycle.lowest_real is None or cycle.lowest_real_month is None:
        return said
    said += (
        f" Less inflation, it was lowest in {_month(when=cycle.lowest_real_month)},"
        f" at {tenths(value=cycle.lowest_real)} points"
    )
    if cycle.latest_real is None or cycle.latest_month == cycle.lowest_real_month:
        return f"{said}."
    return (
        f"{said}, and was {tenths(value=cycle.latest_real)} in"
        f" {_month(when=cycle.latest_month)}."
    )


def _rates(*, money: Money, code: str) -> list[object]:
    rates = money.rates.frame
    shown_codes = m.shown_economies(picked=code, held=money.economies)
    real = m.monthly(rates=rates, codes=shown_codes, measure="real_rate")
    names = {value: name for name, value in money.economies.items()}
    series = [names[each] for each in shown_codes]
    own = m.rate_and_inflation(rates=rates, code=code)
    cycle = m.cycle(rates=rates, code=code)
    return [
        mo.md(
            "## Rates and the rises of 2022\n\nA central bank's rate less"
            " inflation is its real rate: below zero, money lent at it loses"
            " value. " + ("" if cycle is None else cycle_text(cycle=cycle))
        ),
        monthly_lines(
            frame=real,
            series=series,
            measure=Measure(column="rate", title="Points a year", unit=Unit.SHARE),
            titled=Titled(
                title="Real policy rates",
                subtitle=(
                    "Each month's policy rate, at its end, less consumer prices'"
                    f" rise on a year before, from {m.DRAWN_FROM.year}"
                ),
            ),
        ),
        table_view(frame=real, title="Real policy rates", units={"rate": Unit.SHARE}),
        monthly_lines(
            frame=own,
            series=["Policy rate", "Inflation"],
            measure=RATE,
            titled=Titled(
                title=f"The policy rate and inflation in {names[code]}",
                subtitle="Consumer prices' rise on the same month a year before",
            ),
        ),
        table_view(
            frame=own,
            title=f"The policy rate and inflation in {shown(text=names[code])}",
            units={"rate": Unit.SHARE},
        ),
    ]


def _ranked_rates(*, money: Money) -> list[object]:
    when = m.newest_widest(frame=money.rates.frame, period="month", column="real_rate")
    if when is None:
        return []
    ranked = m.ranked(
        frame=money.rates.frame,
        period="month",
        column="real_rate",
        when=when,
        excluded=(),
    ).with_columns(pl.col("value") / 100)
    below = ranked.filter(pl.col("value") < 0).height
    return [
        mo.md(
            f"In {_month(when=when)}, the newest month most economies give,"
            f" {whole(value=below)} of the {whole(value=ranked.height)} had a"
            " policy rate below inflation."
        ),
        ranked_bars(
            frame=ranked,
            measure=Measure(column="value", title="Real policy rate", unit=Unit.SHARE),
            reference=None,
            titled=Titled(
                title=f"Real policy rates in {_month(when=when)}",
                subtitle="The policy rate less consumer prices' rise on a year before",
            ),
        ),
        table_view(
            frame=ranked,
            title=f"Real policy rates in {_month(when=when)}",
            units={"value": Unit.SHARE},
        ),
    ]


def property_text(*, cycle: m.PropertyCycle | None, named: str) -> str:
    if cycle is None:
        return f"The BIS gives no real property prices for {shown(text=named)}."
    said = (
        f"In {shown(text=cycle.name)}, homes' real prices peaked at"
        f" {tenths(value=cycle.peak)} in {_quarter(when=cycle.peak_quarter)}, 2010"
        f" being 100, and were {tenths(value=cycle.latest)} in"
        f" {_quarter(when=cycle.latest_quarter)},"
        f" {percent(value=1 - cycle.latest / cycle.peak)} below the peak."
    )
    if cycle.credit_gap is not None:
        side = "above" if cycle.credit_gap > 0 else "below"
        said += (
            " Credit to households and firms stood"
            f" {tenths(value=abs(cycle.credit_gap))} points of GDP {side} its"
            " long-run trend, the newest quarter given."
        )
    return said


def _property(*, money: Money, code: str) -> list[object]:
    cycles = m.property_cycles(property_=money.property_.frame)
    names = {value: name for name, value in money.economies.items()}
    own = m.property_cycle(property_=money.property_.frame, code=code)
    return [
        mo.md(
            "## Property cycles\n\nHomes' prices less the rise in all prices,"
            " as the BIS deflates them, rise and fall over decades. "
            + property_text(cycle=own, named=names.get(code, code))
        ),
        small_multiples(
            frame=cycles,
            measure=Measure(column="index", title="2010 = 100", unit=Unit.TENTHS),
            period=QUARTER,
            columns=4,
            titled=Titled(
                title="Homes' real prices",
                subtitle=(
                    f"The {m.CYCLES} economies of the longest series, 2010 = 100,"
                    " each on the same scale"
                ),
            ),
        ),
        table_view(
            frame=cycles, title="Homes' real prices", units={"index": Unit.TENTHS}
        ),
    ]


def _credit(*, money: Money) -> list[object]:
    when = m.newest_widest(
        frame=money.property_.frame, period="quarter", column="credit_gap"
    )
    if when is None:
        return []
    gaps = m.ranked(
        frame=money.property_.frame,
        period="quarter",
        column="credit_gap",
        when=when,
        excluded=m.PROPERTY_GROUPS,
    )
    above = gaps.filter(pl.col("value") >= m.FULL_BUFFER_GAP).height
    return [
        mo.md(
            "## Credit gaps\n\nCredit growing far faster than GDP has come"
            " before banking crises, so the Basel Committee asks for a buffer"
            " of capital once credit as a share of GDP is well above its trend."
            f" In {_quarter(when=when)}, {whole(value=above)} of the"
            f" {whole(value=gaps.height)} economies the BIS gives were"
            f" {m.FULL_BUFFER_GAP} points or more above it."
        ),
        ranked_bars(
            frame=gaps,
            measure=Measure(column="value", title="Points of GDP", unit=Unit.TENTHS),
            reference=Reference(
                value=m.FULL_BUFFER_GAP, label="The Basel Committee's full buffer"
            ),
            titled=Titled(
                title=f"Credit-to-GDP gaps in {_quarter(when=when)}",
                subtitle=(
                    "Credit to households and firms as a share of GDP, less its"
                    " long-run trend"
                ),
            ),
        ),
        table_view(
            frame=gaps,
            title=f"Credit-to-GDP gaps in {_quarter(when=when)}",
            units={"value": Unit.TENTHS},
        ),
    ]


def spread_text(*, spread: m.Spread | None) -> str:
    if spread is None:
        return ""
    return (
        f" The euro area's inflation peaked at {tenths(value=spread.euro_area)}%"
        f" in {_month(when=spread.month)}, when it was highest in"
        f" {spread.highest}, {tenths(value=spread.highest_rate)}%, and lowest in"
        f" {spread.lowest}, {tenths(value=spread.lowest_rate)}%."
    )


def _europe(*, money: Money, geo: str) -> list[object]:
    spread = m.dispersion(europe=money.europe.frame)
    own = m.member_lines(europe=money.europe.frame, geo=geo)
    named = m.european_name(geo=geo)
    shown_series = [
        series
        for series in (m.HIGHEST, m.MIDDLE, m.LOWEST, m.european_name(geo=m.EURO_AREA))
        if series in set(spread["series"])
    ]
    return [
        mo.md(
            "## Europe: one money, many prices\n\nThe euro area shares one policy"
            " rate, but its members' prices rose apart."
            + spread_text(spread=m.widest(europe=money.europe.frame))
        ),
        monthly_lines(
            frame=spread,
            series=shown_series,
            measure=RATE,
            titled=Titled(
                title="Inflation across the EU's members",
                subtitle=(
                    "The highest, the median and the lowest of the members each"
                    " month, and the euro area's"
                ),
            ),
        ),
        table_view(
            frame=spread,
            title="Inflation across the EU's members",
            units={"rate": Unit.SHARE},
        ),
        monthly_lines(
            frame=own,
            series=[
                series
                for series in ("Inflation", "Unemployment", "Unemployment under 25")
                if series in set(own["series"])
            ],
            measure=Measure(column="rate", title="Per cent", unit=Unit.SHARE),
            titled=Titled(
                title=f"Inflation and unemployment in {named}",
                subtitle=(
                    "Prices' rise on a year before, and the share of the labour"
                    " force unemployed, seasonally adjusted"
                ),
            ),
        ),
        table_view(
            frame=own,
            title=f"Inflation and unemployment in {shown(text=named)}",
            units={"rate": Unit.SHARE},
        ),
    ]

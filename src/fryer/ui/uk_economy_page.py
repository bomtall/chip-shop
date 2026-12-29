from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING

import marimo as mo

from fryer.core.load import load_declaration
from fryer.derive.uk_economy import Indicator
from fryer.run.status import freshness
from fryer.store.exported import exported
from fryer.ui import uk_economy as figures
from fryer.ui.charts import (
    MONTH_FORMAT,
    OTHER,
    Measure,
    Titled,
    Unit,
    monthly_bars,
    monthly_lines,
    paired_lines,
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
from fryer.ui.published import Compared, compared
from fryer.ui.snapshot import Published, Snapshot, newest_snapshot, published
from fryer.ui.written import decimal, hundredths, percent, pounds, whole

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from pathlib import Path

    import altair as alt
    import polars as pl

    from fryer.core.declaration import Declaration
    from fryer.run.output import AssetFreshness

TITLE = "# The UK economy"
# The address's query names the view, so it can be bookmarked or sent
MONTH, SINCE = "month", "since"
RATE = Measure(column="value", title="Rate over 12 months", unit=Unit.SHARE)
GROWTH = Measure(column="value", title="Growth on a year before", unit=Unit.SHARE)
POINTS = Measure(column="points", title="Percentage points", unit=Unit.POINTS)
INDEX = Measure(column="value", title="Index", unit=Unit.DECIMAL)
WEEKLY_PAY = Measure(
    column="pay", title="Pounds a week, at 2015 prices", unit=Unit.POUNDS
)
WORTH = Measure(column="net_worth", title="Net worth", unit=Unit.POUNDS)
UNEMPLOYMENT = Measure(
    column="unemployment", title="Unemployed, of the labour force", unit=Unit.SHARE
)
VACANCIES = Measure(
    column="vacancy_rate", title="Vacancies, against the labour force", unit=Unit.SHARE
)
# How the ONS dates a figure of three months: the labour force survey's and
# the vacancies' by their middle month, earnings' growth by their last
CENTRED, ENDING = "in the three months centred on", "in the three months to"
# How a rate over 12 months is dated, by its last month, as the bulletins
# of consumer prices and of producer prices each write it
OVER_12, OVER_THE_YEAR = "in the 12 months to", "over the year to"


@dataclass(frozen=True, kw_only=True)
class UkEconomy:
    # What the dashboard reads, once a session: the two aggregates as readers
    # see them, never the series they choose from, and the figures they are
    # checked against; and the months and years to be picked from
    snapshot: Snapshot
    by_month: Published
    by_year: Published
    declarations: tuple[Declaration, ...]
    freshness: tuple[AssetFreshness, ...]
    compared: tuple[Compared, ...]
    months: tuple[date, ...]
    since: tuple[str, ...]


def uk_economy(*, root: Path, datasets: Path) -> UkEconomy | None:
    # root is an access class's tree, read through its ledger export and its
    # objects; None until both aggregates are published
    found = exported(root=root)
    snapshot = newest_snapshot(exported=found)
    if snapshot is None:
        return None
    by_month, by_year = (
        published(root=root, exported=found, snapshot=snapshot, asset=asset)
        for asset in (figures.BY_MONTH, figures.BY_YEAR)
    )
    if by_month is None or by_year is None:
        return None
    declarations = {
        asset: load_declaration(path=datasets / f"{asset}.toml")
        for asset in (figures.BY_MONTH, figures.BY_YEAR)
    }
    # The months the CPI's rate is held for, which the text is picked by
    months = figures.months_held(by_month=by_month.frame, indicator=Indicator.CPI_RATE)
    return UkEconomy(
        snapshot=snapshot,
        by_month=by_month,
        by_year=by_year,
        declarations=tuple(declarations.values()),
        freshness=freshness(exported=found),
        compared=compared(exported=found, snapshot=snapshot, declarations=declarations),
        months=months,
        since=figures.since_choices(months=months),
    )


def month_picker(*, economy: UkEconomy | None, params: Params) -> mo.ui.dropdown | None:
    # A picker of its own, as marimo runs again what reads an element only
    # where a cell names it. The newest month first, each kept in the address
    # as 2024-01
    if economy is None:
        return None
    options = {
        month_text(month=month): f"{month:%Y-%m}" for month in reversed(economy.months)
    }
    return picker(label="Month", options=options, params=params, name=MONTH)


def since_picker(*, economy: UkEconomy | None, params: Params) -> mo.ui.dropdown | None:
    if economy is None:
        return None
    options = {year: year for year in economy.since}
    return picker(label="Charts from", options=options, params=params, name=SINCE)


def uk_economy_page(
    *,
    economy: UkEconomy | None,
    month: mo.ui.dropdown | None,
    since: mo.ui.dropdown | None,
) -> mo.Html:
    if economy is None or month is None or since is None:
        return mo.md(
            f"{TITLE}\n\nNo figures of the UK economy are published yet: they"
            f" need {figures.BY_MONTH} and {figures.BY_YEAR}."
        )
    return mo.vstack(
        [
            mo.md(TITLE),
            mo.hstack([month, since], justify="start"),
            *_shown(
                economy=economy,
                month=date.fromisoformat(f"{month.value}-01"),
                since=date(int(since.value), 1, 1),
            ),
        ]
    )


def month_text(*, month: date) -> str:
    # As the charts' tooltips write it
    return f"{month:{MONTH_FORMAT}}"


def _shown(*, economy: UkEconomy, month: date, since: date) -> list[object]:
    frame = economy.by_month.frame
    return [
        mo.md(
            version_text(
                snapshot=economy.snapshot,
                freshness=economy.freshness,
                published=(economy.by_month, economy.by_year),
            )
        ),
        *_prices(frame=frame, month=month, since=since),
        *_work(frame=frame, month=month, since=since),
        *_pay(frame=frame, month=month, since=since),
        *_trade(frame=frame, month=month, since=since),
        *_balance_sheet(frame=economy.by_year.frame, month=month, since=since),
        mo.md(checked_section(compared=economy.compared)),
        mo.md(
            "## Licence and attribution\n\n"
            + licence_text(declarations=economy.declarations)
        ),
    ]


def rate_text(*, dated: figures.Dated, of: str) -> str:
    # A rate in per cent, as the ONS writes it, and the months it is of
    return (
        f"{percent(value=dated.value * figures.PERCENT)} {of}"
        f" {month_text(month=dated.month)}"
    )


def moved(*, dated: figures.Dated | None, lead: date, of: str) -> str:
    # How far one thing moved, by a rate in per cent, said after the thing,
    # as the CPI or pay: a fall as a fall, the months the rate is of named
    # where they are not the lead's, and a rate not yet published as missing
    if dated is None:
        return "has no rate published yet"
    if dated.value == 0:
        said = "did not change"
    else:
        way = "rose" if dated.value > 0 else "fell"
        said = f"{way} by {percent(value=abs(dated.value) * figures.PERCENT)}"
    if dated.month == lead:
        return said
    return f"{said} {of} {month_text(month=dated.month)}"


def _charted(
    *,
    chart: alt.TopLevelMixin,
    frame: pl.DataFrame,
    titled: Titled,
    units: Mapping[str, Unit],
) -> list[object]:
    # Each chart with its numbers folded away beneath it
    return [chart, table_view(frame=frame, title=titled.title, units=units)]


def _lines(
    *,
    frame: pl.DataFrame,
    series: Sequence[str],
    measure: Measure,
    titled: Titled,
) -> list[object]:
    return _charted(
        chart=monthly_lines(frame=frame, series=series, measure=measure, titled=titled),
        frame=frame,
        titled=titled,
        units={measure.column: measure.unit},
    )


def prices_text(
    *, frame: pl.LazyFrame, month: date, drawn: pl.DataFrame, since: date
) -> str:
    cpi = figures.newest_at(by_month=frame, indicator=Indicator.CPI_RATE, month=month)
    if cpi is None:
        return f"## Prices\n\nNo CPI rate is published for {month_text(month=month)}."
    cpih, rpi = (
        moved(
            dated=figures.newest_at(by_month=frame, indicator=indicator, month=month),
            lead=cpi.month,
            of=OVER_12,
        )
        for indicator in (Indicator.CPIH_RATE, Indicator.RPI_RATE)
    )
    said = [
        (
            f"{OVER_12.capitalize()} {month_text(month=cpi.month)}, the Consumer"
            f" Prices Index (CPI) {moved(dated=cpi, lead=cpi.month, of=OVER_12)};"
            f" the CPIH, which counts the costs of owning a home too, {cpih}; and"
            f" the RPI, which the ONS keeps as a legacy measure, {rpi}."
        )
    ]
    peak = figures.peak(frame=drawn, series=figures.PRICES[Indicator.CPI_RATE])
    if peak is not None:
        said.append(
            f"Since {since.year}, the CPI's rate was highest in"
            f" {month_text(month=peak.month)}, at {percent(value=peak.value)}."
        )
    parts = [
        part
        for part in figures.parts_of(by_month=frame, month=cpi.month)
        if part.name != OTHER
    ]
    if parts:
        said.append(
            f"{parts[0].name} added the most to the CPI's rate of the groups"
            f" drawn apart, {hundredths(value=parts[0].points)} percentage points."
        )
    return "## Prices\n\n" + " ".join(said)


def _prices(*, frame: pl.LazyFrame, month: date, since: date) -> list[object]:
    drawn = figures.drawn(
        by_month=frame, shown=figures.PRICES, since=since, scale=figures.PERCENT
    )
    parts = figures.contributions(by_month=frame, since=since)
    goods = figures.drawn(
        by_month=frame,
        shown=figures.GOODS_AND_SERVICES,
        since=since,
        scale=figures.PERCENT,
    )
    made_up = Titled(
        title="What made up the CPI's rate",
        subtitle=(
            "What each group added, in percentage points; household energy is"
            " in housing and household services, motor fuel in transport"
        ),
    )
    return [
        mo.md(prices_text(frame=frame, month=month, drawn=drawn, since=since)),
        *_lines(
            frame=drawn,
            series=list(figures.PRICES.values()),
            measure=RATE,
            titled=Titled(
                title="Inflation",
                subtitle="How far each index rose over the 12 months to each month",
            ),
        ),
        *_charted(
            chart=monthly_bars(
                frame=parts,
                series=[*figures.CONTRIBUTIONS.values(), OTHER],
                measure=POINTS,
                titled=made_up,
            ),
            frame=parts,
            titled=made_up,
            units={POINTS.column: POINTS.unit},
        ),
        *_lines(
            frame=goods,
            series=list(figures.GOODS_AND_SERVICES.values()),
            measure=RATE,
            titled=Titled(
                title="Goods, services and the core",
                subtitle=(
                    "The CPI's rates for goods, services, and all but energy, food,"
                    " alcohol and tobacco"
                ),
            ),
        ),
    ]


def work_text(*, frame: pl.LazyFrame, month: date, curve: pl.DataFrame) -> str:
    said = []
    rate = figures.newest_at(
        by_month=frame, indicator=Indicator.UNEMPLOYMENT_RATE, month=month
    )
    if rate is not None:
        said.append(
            "Unemployment was"
            f" {rate_text(dated=rate, of=f'of the labour force {CENTRED}')}."
        )
    vacancies = figures.newest_at(
        by_month=frame, indicator=Indicator.VACANCIES, month=month
    )
    if vacancies is not None:
        said.append(
            f"Employers had {_thousands(value=vacancies.value)} vacancies"
            f" {CENTRED} {month_text(month=vacancies.month)}."
        )
    per = figures.newest_at(
        by_month=frame, indicator=Indicator.UNEMPLOYED_PER_VACANCY, month=month
    )
    if per is not None:
        said.append(
            f"There were {decimal(value=per.value)} unemployed people for each"
            f" vacancy {CENTRED} {month_text(month=per.month)}."
        )
    claimants = figures.newest_at(
        by_month=frame, indicator=Indicator.CLAIMANTS, month=month
    )
    if claimants is not None:
        said.append(
            f"{_thousands(value=claimants.value)} people claimed unemployment"
            f" benefits in {month_text(month=claimants.month)}."
        )
    tightest = figures.tightest(curve=curve)
    if tightest is not None:
        said.append(
            "Of the months drawn, vacancies were most against the labour force"
            f" {CENTRED} {month_text(month=tightest.month)}, at"
            f" {percent(value=tightest.vacancy_rate)} of it, when"
            f" {percent(value=tightest.unemployment)} of it was unemployed."
        )
    return "## Work and pay\n\n" + " ".join(said)


def _thousands(*, value: float) -> str:
    return whole(value=round(value * figures.THOUSAND))


def _work(*, frame: pl.LazyFrame, month: date, since: date) -> list[object]:
    curve = figures.beveridge(by_month=frame, since=since)
    titled = Titled(
        title="Vacancies against unemployment",
        subtitle=(
            "The Beveridge curve: each point three months, centred on the month;"
            " up and to the left, a tighter labour market"
        ),
    )
    return [
        mo.md(work_text(frame=frame, month=month, curve=curve)),
        *_charted(
            chart=paired_lines(
                frame=curve,
                series=list(figures.ERAS),
                x=UNEMPLOYMENT,
                y=VACANCIES,
                titled=titled,
            ),
            frame=curve,
            titled=titled,
            units={UNEMPLOYMENT.column: Unit.SHARE, VACANCIES.column: Unit.SHARE},
        ),
    ]


def pay_text(*, frame: pl.LazyFrame, month: date) -> str:
    said = []
    regular = figures.newest_at(
        by_month=frame, indicator=Indicator.REGULAR_PAY_GROWTH, month=month
    )
    if regular is not None:
        real = figures.newest_at(
            by_month=frame, indicator=Indicator.REAL_REGULAR_PAY_GROWTH, month=month
        )
        lead = regular.month
        said.append(
            f"{ENDING.capitalize()} {month_text(month=lead)}, regular pay, without"
            f" bonuses, {moved(dated=regular, lead=lead, of=ENDING)} on a year"
            " before, and regular pay after inflation"
            f" {moved(dated=real, lead=lead, of=ENDING)}."
        )
    pay = figures.newest_at(
        by_month=frame, indicator=Indicator.REAL_REGULAR_PAY, month=month
    )
    if pay is not None:
        said.append(_trend_text(frame=frame, pay=pay))
    return " ".join(said)


def _trend_text(*, frame: pl.LazyFrame, pay: figures.Dated) -> str:
    # Real regular pay is of the month alone. Its trend is fitted to every
    # month held, so it is said whichever year the charts start at
    level = (
        f"Regular pay after inflation was {pounds(value=pay.value)} a week at 2015"
        f" prices in {month_text(month=pay.month)}"
    )
    gap = figures.trend_gap(by_month=frame, month=pay.month)
    if gap is None:
        return (
            f"{level}; it has no trend, as too few of its months before 2008 are"
            " held to fit one to."
        )
    side = "below" if gap < 0 else "above"
    return (
        f"{level}, {percent(value=abs(gap))} {side} where its growth from 2000 to"
        " 2007 would have taken it."
    )


def _pay(*, frame: pl.LazyFrame, month: date, since: date) -> list[object]:
    growth = figures.drawn(
        by_month=frame, shown=figures.PAY, since=since, scale=figures.PERCENT
    )
    trend = figures.pay_trend(by_month=frame, since=since)
    return [
        mo.md(pay_text(frame=frame, month=month)),
        *_lines(
            frame=growth,
            series=list(figures.PAY.values()),
            measure=GROWTH,
            titled=Titled(
                title="Pay growth",
                subtitle=(
                    "Average weekly earnings in the three months to each month, on"
                    " a year before; after inflation by the CPIH"
                ),
            ),
        ),
        *_lines(
            frame=trend,
            series=[figures.PAY_SERIES, figures.TREND_SERIES],
            measure=WEEKLY_PAY,
            titled=Titled(
                title="Real pay against its trend",
                subtitle=(
                    "Regular pay after inflation, and its growth from 2000 to"
                    " 2007 carried on"
                ),
            ),
        ),
    ]


def trade_text(*, frame: pl.LazyFrame, month: date) -> str:
    said = []
    volume = figures.newest_at(
        by_month=frame, indicator=Indicator.RETAIL_VOLUME, month=month
    )
    if volume is not None:
        before = figures.year_before(
            by_month=frame, indicator=Indicator.RETAIL_VOLUME, month=volume.month
        )
        change = (
            ""
            if before is None
            else (
                f", {percent(value=abs(volume.value / before - 1))}"
                f" {'above' if volume.value >= before else 'below'} a year before"
            )
        )
        said.append(
            f"The volume of retail sales was {decimal(value=volume.value)} on its"
            f" index in {month_text(month=volume.month)}{change}."
        )
    online = figures.newest_at(
        by_month=frame, indicator=Indicator.ONLINE_SHARE, month=month
    )
    if online is not None:
        said.append(
            f"Online sales were {rate_text(dated=online, of='of all but fuel in')}."
        )
    paid = figures.newest_at(
        by_month=frame, indicator=Indicator.PPI_INPUT_RATE, month=month
    )
    if paid is not None:
        charged = figures.newest_at(
            by_month=frame, indicator=Indicator.PPI_OUTPUT_RATE, month=month
        )
        lead = paid.month
        said.append(
            f"{OVER_THE_YEAR.capitalize()} {month_text(month=lead)}, what"
            " manufacturers paid for their materials and fuels"
            f" {moved(dated=paid, lead=lead, of=OVER_THE_YEAR)}, and what they"
            " charged for what they made"
            f" {moved(dated=charged, lead=lead, of=OVER_THE_YEAR)}."
        )
    return "## Shops and factories\n\n" + " ".join(said)


def _trade(*, frame: pl.LazyFrame, month: date, since: date) -> list[object]:
    retail = figures.drawn(by_month=frame, shown=figures.RETAIL, since=since, scale=1)
    producers = figures.drawn(
        by_month=frame, shown=figures.PRODUCERS, since=since, scale=figures.PERCENT
    )
    return [
        mo.md(trade_text(frame=frame, month=month)),
        *_lines(
            frame=retail,
            series=list(figures.RETAIL.values()),
            measure=INDEX,
            titled=Titled(
                title="Retail sales",
                subtitle=(
                    "What shops sold, fuel included, as indices of one base year;"
                    " the gap between them is prices"
                ),
            ),
        ),
        *_lines(
            frame=producers,
            series=list(figures.PRODUCERS.values()),
            measure=RATE,
            titled=Titled(
                title="Factory and shop prices",
                subtitle=(
                    "The CPI's rate for goods, and what manufacturers paid and"
                    " charged, over 12 months"
                ),
            ),
        ),
    ]


def balance_text(*, worth: figures.NetWorth | None, month: date) -> str:
    # Of the newest year ended by the month picked, as each other figure is
    # the newest of it or before
    heading = "## The nation's balance sheet\n\n"
    if worth is None:
        return (
            f"{heading}No year of the balance sheet published here ended by"
            f" {month_text(month=month)}."
        )
    return (
        f"{heading}At the end of {worth.year}, the UK's net worth was"
        f" {figures.trillions(value=worth.total)}, of which households held"
        f" {figures.trillions(value=worth.households)}. Land was"
        f" {percent(value=worth.land_share)} of it."
    )


def _balance_sheet(*, frame: pl.LazyFrame, month: date, since: date) -> list[object]:
    held = figures.sectors(by_year=frame, since=since.year)
    titled = Titled(
        title="Net worth by sector",
        subtitle=(
            "What each sector owned less what it owed at the end of each year,"
            " at that year's prices"
        ),
    )
    return [
        mo.md(
            balance_text(
                worth=figures.net_worth(by_year=frame, month=month), month=month
            )
        ),
        *_charted(
            chart=yearly_lines(
                frame=held,
                series=list(figures.SECTORS.values()),
                measure=WORTH,
                titled=titled,
            ),
            frame=held,
            titled=titled,
            units={WORTH.column: WORTH.unit},
        ),
    ]

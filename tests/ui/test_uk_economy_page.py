from datetime import date
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.cli.checkout import DATASETS
from fryer.derive.uk_economy import Indicator
from fryer.store.exported import exported
from fryer.store.interface import StoreError
from fryer.ui import dashboard
from fryer.ui.areas import REGIONS
from fryer.ui.published import Outcome
from fryer.ui.snapshot import newest_snapshot, published
from fryer.ui.uk_economy import (
    BY_MONTH,
    BY_YEAR,
    GOODS_AND_SERVICES,
    PRODUCERS,
    Dated,
    NetWorth,
)
from fryer.ui.uk_economy_page import (
    TITLE,
    balance_text,
    month_picker,
    moved,
    pay_text,
    prices_text,
    rate_text,
    since_picker,
    trade_text,
    uk_economy,
    uk_economy_page,
    work_text,
)
from tests.ui.dashboard_space import without_objects
from tests.ui.space import Page, chart_specs, page_text, read, sample_space
from tests.ui.test_dashboard import Address
from tests.ui.uk_economy_space import READ, uk_economy_space

if TYPE_CHECKING:
    from pathlib import Path

    import marimo as mo

    from fryer.core.declaration import AssetName
    from fryer.store.exported import Exported
    from fryer.ui.snapshot import Published, Snapshot

# The examples' newest month, which the page sums up first, and the year ten
# before it, which its charts start at
NEWEST, SINCE = "2026-11", "2016"
NOVEMBER = date(2026, 11, 1)


@pytest.fixture(scope="module")
def space(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return uk_economy_space(folder=tmp_path_factory.mktemp("uk_economy"))


def _drawn(*, root: Path, asked: Address) -> mo.Html:
    economy = uk_economy(root=root, datasets=DATASETS)
    month = month_picker(economy=economy, params=asked)
    since = since_picker(economy=economy, params=asked)
    return uk_economy_page(economy=economy, month=month, since=since)


def _page(*, space: Path, asked: Address) -> str:
    return read(drawn=_drawn(root=space, asked=asked))


def _empty() -> pl.LazyFrame:
    return pl.LazyFrame(
        schema={"indicator": pl.String, "month": pl.Date, "value": pl.Float64}
    )


def _of(*, indicator: Indicator, values: dict[date, float]) -> pl.LazyFrame:
    # One indicator's figures, as the monthly aggregate holds them
    return pl.LazyFrame(
        {
            "indicator": [str(indicator)] * len(values),
            "month": list(values),
            "value": list(values.values()),
        },
        schema={"indicator": pl.String, "month": pl.Date, "value": pl.Float64},
    )


def test_a_space_without_the_aggregates_has_no_figures(tmp_path: Path) -> None:
    # The sample export publishes sales, but neither aggregate
    economy = uk_economy(root=sample_space(folder=tmp_path), datasets=DATASETS)

    page = read(drawn=uk_economy_page(economy=economy, month=None, since=None))

    assert economy is None
    assert f"they need {BY_MONTH} and {BY_YEAR}" in page


def test_a_space_no_run_has_published_has_no_figures(tmp_path: Path) -> None:
    assert uk_economy(root=tmp_path, datasets=DATASETS) is None
    assert month_picker(economy=None, params=Address()) is None
    assert since_picker(economy=None, params=Address()) is None


def test_the_months_and_years_are_picked_from_what_is_published(space: Path) -> None:
    economy = uk_economy(root=space, datasets=DATASETS)

    month = month_picker(economy=economy, params=Address())
    since = since_picker(economy=economy, params=Address())

    assert month is not None
    assert since is not None
    assert (month.value, since.value) == (NEWEST, SINCE)
    assert list(month.options)[:2] == ["November 2026", "October 2026"]
    assert month.options["June 2000"] == "2000-06"
    assert list(since.options)[:3] == [SINCE, "2026", "2025"]


def test_the_page_sums_up_the_newest_month_from_the_aggregates(space: Path) -> None:
    economy = uk_economy(root=space, datasets=DATASETS)
    page = _page(space=space, asked=Address())

    assert "<h2" in page
    assert (
        "In the 12 months to November 2026, the Consumer Prices Index (CPI) rose by"
        " 2.9%; the CPIH, which counts the costs of owning a home too, rose by 3.1%;"
        " and the RPI, which the ONS keeps as a legacy measure, rose by 3.7%."
    ) in page
    assert "Since 2016, the CPI's rate was highest in October 2022, at 11.1%" in page
    assert "Unemployment was 4.7% of the labour force" in page
    assert "Online sales were 29.8% of all but fuel in November 2026" in page
    assert "the UK's net worth was £13.5 trillion" in page
    assert f"<code>{BY_MONTH}</code>: key all" in page
    # Each cited figure is held by the example as published
    assert economy is not None
    assert page.count(f"<td>{Outcome.WITHIN}</td>") == len(economy.compared)
    assert "Licence: OGL-3.0." in page


def test_a_month_and_a_start_picked_from_the_address_are_drawn(space: Path) -> None:
    page = _page(space=space, asked=Address(month="2022-10", since="2000"))

    assert "In the 12 months to October 2022, the Consumer Prices Index (CPI)" in page
    assert "Since 2000, the CPI's rate was highest in October 2022" in page
    assert (
        "Housing and household services added the most to the CPI's rate of the"
        " groups drawn apart, 3.70 percentage points."
    ) in page
    # Real pay is of the month alone, its growth of the three months to it
    assert (
        "In the three months to October 2022, regular pay, without bonuses, rose by"
        " 6.0% on a year before, and regular pay after inflation fell by 3.2%."
    ) in page
    assert "Regular pay after inflation was £461 a week at 2015 prices in" in page


def test_the_numbers_beneath_the_charts_are_written_as_the_ons_gives_them(
    space: Path,
) -> None:
    page = _page(space=space, asked=Address())

    # What housing added in October 2022, to hundredths, and the government's
    # net worth at the end of 2023, below nothing
    assert "<td>3.70</td>" in page
    assert "<td>-£301,200,000,000</td>" in page


def test_real_pay_is_set_against_its_trend_before_the_charts_start(
    space: Path,
) -> None:
    page = _page(space=space, asked=Address(month="2010-06", since=SINCE))

    assert (
        "Regular pay after inflation was £452 a week at 2015 prices in June 2010,"
    ) in page
    assert "where its growth from 2000 to 2007 would have taken it." in page


@pytest.mark.parametrize(
    ("month", "said"),
    [
        (NEWEST, "At the end of 2025, the UK's net worth was £13.5 trillion"),
        ("2025-11", "At the end of 2024, the UK's net worth was"),
        ("2023-06", "No year of the balance sheet published here ended by June 2023."),
    ],
)
def test_the_balance_sheet_is_of_the_newest_year_ended_by_the_month(
    space: Path, month: str, said: str
) -> None:
    page = _page(space=space, asked=Address(month=month))

    assert said in page


def test_a_rate_is_said_with_its_month() -> None:
    dated = Dated(month=NOVEMBER, value=3.6)

    assert rate_text(dated=dated, of="in") == "3.6% in November 2026"


@pytest.mark.parametrize(
    ("dated", "said"),
    [
        (Dated(month=NOVEMBER, value=3.6), "rose by 3.6%"),
        (Dated(month=NOVEMBER, value=-0.1), "fell by 0.1%"),
        (Dated(month=NOVEMBER, value=0.0), "did not change"),
        (Dated(month=date(2026, 10, 1), value=-2.0), "fell by 2.0% to October 2026"),
        (None, "has no rate published yet"),
    ],
)
def test_a_move_is_said_as_a_rise_or_a_fall_with_its_month_unless_its_lead_s(
    dated: Dated | None, said: str
) -> None:
    assert moved(dated=dated, lead=NOVEMBER, of="to") == said


def test_a_month_before_the_series_says_only_what_is_held() -> None:
    empty = _empty()
    curve = pl.DataFrame(
        schema={
            "month": pl.Date,
            "series": pl.String,
            "unemployment": pl.Float64,
            "vacancy_rate": pl.Float64,
        }
    )
    drawn = pl.DataFrame(
        schema={"month": pl.Date, "series": pl.String, "value": pl.Float64}
    )

    prices = prices_text(frame=empty, month=NOVEMBER, drawn=drawn, since=NOVEMBER)
    work = work_text(frame=empty, month=NOVEMBER, curve=curve)
    trade = trade_text(frame=empty, month=NOVEMBER)

    assert prices.endswith("No CPI rate is published for November 2026.")
    assert work == "## Work and pay\n\n"
    assert trade.endswith("## Shops and factories\n\n")


def test_a_year_on_year_change_is_said_only_with_a_year_before() -> None:
    frame = pl.LazyFrame(
        {
            "indicator": [str(Indicator.RETAIL_VOLUME)] * 2,
            "month": [date(2025, 11, 1), NOVEMBER],
            "value": [100.0, 98.0],
        }
    )

    text = trade_text(frame=frame, month=NOVEMBER)
    alone = trade_text(frame=frame.tail(1), month=NOVEMBER)

    assert "98.0 on its index in November 2026, 2.0% below a year before." in text
    assert "98.0 on its index in November 2026." in alone


def test_the_balance_sheet_says_so_when_no_year_is_held() -> None:
    worth = NetWorth(year=2025, total=1.35e13, households=1.1e13, land_share=0.5)

    assert "Land was 50.0% of it." in balance_text(worth=worth, month=NOVEMBER)
    assert balance_text(worth=None, month=NOVEMBER).endswith(
        "No year of the balance sheet published here ended by November 2026."
    )


def test_the_dashboard_runs_as_marimo_runs_it(
    space: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = page_text(page=Page.UK_ECONOMY, root=space, monkeypatch=monkeypatch)

    assert TITLE.removeprefix("# ") in text
    assert "In the 12 months to November 2026" in text


def test_a_month_without_the_groups_or_a_peak_drawn_says_its_rates_alone() -> None:
    frame = pl.LazyFrame(
        {
            "indicator": [str(Indicator.CPI_RATE)],
            "month": [NOVEMBER],
            "value": [3.6],
        }
    )
    drawn = pl.DataFrame(
        schema={"month": pl.Date, "series": pl.String, "value": pl.Float64}
    )

    text = prices_text(frame=frame, month=NOVEMBER, drawn=drawn, since=NOVEMBER)

    assert text.endswith(
        "the Consumer Prices Index (CPI) rose by 3.6%; the CPIH, which counts the"
        " costs of owning a home too, has no rate published yet; and the RPI,"
        " which the ONS keeps as a legacy measure, has no rate published yet."
    )


def test_pay_is_said_against_its_trend_or_why_it_has_none() -> None:
    # Pay flat at £600 a week before 2008, so its trend is £600 a week
    growth = pl.concat(
        [
            _of(indicator=Indicator.REGULAR_PAY_GROWTH, values={NOVEMBER: 3.4}),
            _of(indicator=Indicator.REAL_REGULAR_PAY_GROWTH, values={NOVEMBER: -0.2}),
        ]
    )
    pay = _of(indicator=Indicator.REAL_REGULAR_PAY, values={NOVEMBER: 480.0})
    before = _of(
        indicator=Indicator.REAL_REGULAR_PAY,
        values={date(2000, 1, 1): 600.0, date(2007, 1, 1): 600.0},
    )

    text = pay_text(frame=pl.concat([growth, pay, before]), month=NOVEMBER)
    untrended = pay_text(frame=pl.concat([growth, pay]), month=NOVEMBER)

    assert text.startswith(
        "In the three months to November 2026, regular pay, without bonuses, rose"
        " by 3.4% on a year before, and regular pay after inflation fell by 0.2%."
    )
    assert text.endswith(
        "Regular pay after inflation was £480 a week at 2015 prices in November"
        " 2026, 20.0% below where its growth from 2000 to 2007 would have taken it."
    )
    assert untrended.endswith(
        "£480 a week at 2015 prices in November 2026; it has no trend, as too few"
        " of its months before 2008 are held to fit one to."
    )
    assert pay_text(frame=_empty(), month=NOVEMBER) == ""


def test_a_fall_in_producer_prices_is_said_as_a_fall() -> None:
    frame = _of(indicator=Indicator.PPI_INPUT_RATE, values={NOVEMBER: -2.0})

    text = trade_text(frame=frame, month=NOVEMBER)

    assert text.endswith(
        "Over the year to November 2026, what manufacturers paid for their"
        " materials and fuels fell by 2.0%, and what they charged for what they"
        " made has no rate published yet."
    )


def test_the_cpi_s_rate_for_goods_keeps_its_colour_on_both_its_charts(
    space: Path,
) -> None:
    specs = chart_specs(drawn=_drawn(root=space, asked=Address()))

    colours = []
    for title, shown in (
        ("Goods, services and the core", GOODS_AND_SERVICES),
        ("Factory and shop prices", PRODUCERS),
    ):
        scale = specs[title]["layer"][0]["encoding"]["color"]["scale"]
        named = dict(zip(scale["domain"], scale["range"], strict=True))
        colours.append(named[shown[Indicator.CPI_GOODS_RATE]])

    assert len(set(colours)) == 1


def test_the_page_reads_the_aggregates_and_never_the_series_they_choose_from(
    space: Path, tmp_path: Path
) -> None:
    # The space again, without the objects of what the page does not show,
    # the six ONS datasets among them, so a read of any would fail
    root = without_objects(space=space, kept=(BY_MONTH, BY_YEAR), to=tmp_path / "space")
    found = exported(root=root)
    snapshot = newest_snapshot(exported=found)
    assert snapshot is not None
    for read_from in READ:
        with pytest.raises(StoreError):
            published(root=root, exported=found, snapshot=snapshot, asset=read_from)

    page = read(drawn=_drawn(root=root, asked=Address()))

    assert "In the 12 months to November 2026" in page
    assert "the UK's net worth was £13.5 trillion" in page


def test_the_page_maps_nothing_so_reads_no_outlines(
    space: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Through the loader every dashboard shares, which reads the outlines
    # only for a page that maps the regions, and gives their licence only then
    asked: list[str] = []

    def recorded(
        *, root: Path, exported: Exported, snapshot: Snapshot, asset: AssetName
    ) -> Published | None:
        asked.append(asset)
        return published(root=root, exported=exported, snapshot=snapshot, asset=asset)

    monkeypatch.setattr(dashboard, "published", recorded)
    economy = uk_economy(root=space, datasets=DATASETS)

    assert economy is not None
    assert asked == [BY_MONTH, BY_YEAR]
    assert REGIONS not in asked
    assert [each.name for each in economy.declarations] == [BY_MONTH, BY_YEAR]

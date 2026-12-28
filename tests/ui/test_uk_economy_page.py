from datetime import date
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.cli.checkout import DATASETS
from fryer.derive.uk_economy import Indicator
from fryer.ui.published import Outcome
from fryer.ui.uk_economy import (
    BY_MONTH,
    BY_YEAR,
    PAY_SERIES,
    TREND_SERIES,
    Dated,
    NetWorth,
)
from fryer.ui.uk_economy_page import (
    TITLE,
    alongside,
    balance_text,
    month_picker,
    pay_text,
    prices_text,
    rate_text,
    since_picker,
    trade_text,
    uk_economy,
    uk_economy_page,
    work_text,
)
from tests.ui.space import Page, page_text, read, sample_space
from tests.ui.test_dashboard import Address
from tests.ui.uk_economy_space import uk_economy_space

if TYPE_CHECKING:
    from pathlib import Path

# The examples' newest month, which the page sums up first, and the year ten
# before it, which its charts start at
NEWEST, SINCE = "2026-11", "2016"
NOVEMBER = date(2026, 11, 1)


@pytest.fixture(scope="module")
def space(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return uk_economy_space(folder=tmp_path_factory.mktemp("uk_economy"))


def _page(*, space: Path, asked: Address) -> str:
    economy = uk_economy(root=space, datasets=DATASETS)
    month = month_picker(economy=economy, params=asked)
    since = since_picker(economy=economy, params=asked)
    return read(drawn=uk_economy_page(economy=economy, month=month, since=since))


def _empty() -> pl.LazyFrame:
    return pl.LazyFrame(
        schema={"indicator": pl.String, "month": pl.Date, "value": pl.Float64}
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
    assert "In the 12 months to November 2026, consumer prices rose by 2.9%" in page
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

    assert "In the 12 months to October 2022, consumer prices rose by 11.1%" in page
    assert "Since 2000, the CPI's rate was highest in October 2022" in page
    assert "Housing added the most to it" in page
    assert "in the three months to October 2022" in page


def test_a_rate_is_said_with_its_month_unless_its_lead_s() -> None:
    dated = Dated(month=NOVEMBER, value=3.6)

    assert rate_text(dated=dated, of="in") == "3.6% in November 2026"
    assert rate_text(dated=None, of="in") == "not yet published"
    assert alongside(dated=dated, lead=NOVEMBER, of="in") == "3.6%"
    assert alongside(dated=dated, lead=date(2026, 12, 1), of="in") == (
        "3.6% in November 2026"
    )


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

    assert "Land was 50.0% of it." in balance_text(worth=worth)
    assert balance_text(worth=None).endswith(
        "No year of the balance sheet is published here."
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
        "by the CPIH, which counts the costs of owning a home"
        " too, and by not yet published by the RPI, which the ONS keeps as a"
        " legacy measure."
    )


def test_pay_is_said_against_its_trend_only_where_both_are_held() -> None:
    frame = pl.LazyFrame(
        {
            "indicator": [
                str(Indicator.REGULAR_PAY_GROWTH),
                str(Indicator.REAL_REGULAR_PAY_GROWTH),
                str(Indicator.REAL_REGULAR_PAY),
            ],
            "month": [NOVEMBER] * 3,
            "value": [3.4, -0.2, 480.0],
        }
    )
    trend = pl.DataFrame(
        {
            "month": [NOVEMBER] * 2,
            "series": [PAY_SERIES, TREND_SERIES],
            "pay": [480.0, 600.0],
        }
    )

    text = pay_text(frame=frame, month=NOVEMBER, trend=trend)
    untrended = pay_text(frame=frame, month=NOVEMBER, trend=trend.head(1))

    assert text.startswith(
        "Regular pay, without bonuses, grew by 3.4% on a year before in the three"
        " months to November 2026, and by -0.2% after inflation."
    )
    assert "At £480 a week at 2015 prices in the three months to November 2026," in text
    assert "it was 20.0% below where its growth from 2000 to 2007" in text
    assert untrended.endswith("after inflation.")
    assert pay_text(frame=_empty(), month=NOVEMBER, trend=trend) == ""

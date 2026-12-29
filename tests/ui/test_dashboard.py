from datetime import date

import marimo as mo
import polars as pl
import pytest

from fryer.core.ids import ContentHash
from fryer.run.output import AssetFreshness
from fryer.store.exported import NOTHING
from fryer.ui.charts import Unit
from fryer.ui.dashboard import (
    compared_table,
    keys_text,
    licence_text,
    picker,
    quotes_text,
    table_view,
    version_text,
)
from fryer.ui.house_prices import BY_BAND, BY_REGION
from fryer.ui.published import Compared, Outcome, compared
from fryer.ui.snapshot import Published
from fryer.ui.written import (
    count_of,
    figure_text,
    fine_percent,
    hundredths,
    month_text,
    percent,
    plural,
    pounds,
    tenths,
    times,
    whole,
)
from tests.cli.fixture import SALES
from tests.examples.golden import declaration
from tests.store.sample_export import sample_time, synthetic_hash
from tests.ui.space import read
from tests.ui.test_compared import DECLARATIONS, FIGURES, SNAPSHOT

CONTENT = ContentHash(synthetic_hash(label="regions 2024"))


class Address(dict[str, str]):
    # A page's query, as mo.query_params keeps it
    def set(self, key: str, value: str, /) -> None:
        self[key] = value


@pytest.mark.parametrize(("asked", "picked"), [({"region": "Q2"}, "Q2"), ({}, "Q1")])
def test_a_picker_starts_at_the_address_s_choice_or_else_the_first(
    asked: dict[str, str], picked: str
) -> None:
    chosen = picker(
        label="Region",
        options={"First": "Q1", "Second": "Q2"},
        params=Address(asked),
        name="region",
    )

    assert chosen.value == picked


def test_a_picker_ignores_a_choice_it_does_not_offer() -> None:
    chosen = picker(
        label="Region",
        options={"First": "Q1"},
        params=Address({"region": "Q9"}),
        name="region",
    )

    assert chosen.value == "Q1"


@pytest.mark.parametrize(
    ("keys", "said"),
    [(("2026-11",), "key 2026-11"), (("2022", "2021", "2023"), "3 keys, 2021 to 2023")],
)
def test_keys_are_said_by_their_ends(keys: tuple[str, ...], said: str) -> None:
    assert keys_text(keys=keys) == said


def test_the_version_says_the_snapshot_and_what_each_asset_was_built_from() -> None:
    published = Published(
        asset=BY_REGION,
        keys={"2024": CONTENT},
        frame=pl.LazyFrame(),
        built_from={"2024": {SALES: ("2024",)}},
        built_with={"2024": {SALES: frozenset({CONTENT})}},
    )
    fresh = AssetFreshness(
        asset=BY_REGION, newest_key="2024", changed_at=sample_time(day=3, minute=8)
    )

    text = read(
        drawn=mo.md(
            version_text(snapshot=SNAPSHOT, freshness=[fresh], published=[published])
        )
    )

    assert "From the snapshot of run <code>sample-run-3</code>, which started" in text
    assert (
        f"<code>{BY_REGION}</code>: key 2024, last changed 2026-11-03T02:08:00Z,"
        f" built from <code>{SALES}</code> key 2024." in text
    )


def test_a_licence_shared_by_two_assets_is_said_once() -> None:
    declared = [declaration(asset=asset) for asset in (BY_REGION, BY_BAND)]

    text = licence_text(declarations=declared)

    assert text.count("Licence: OGL") == 1


def test_each_figure_is_set_against_what_its_check_measured_in_its_unit() -> None:
    # The share of 2016 is allowed half a point either side, London's median
    # of 2024 half a per cent of it
    (asset, share), (_, median) = FIGURES[0], FIGURES[-1]
    rows = [
        Compared(
            asset=asset,
            figure=share,
            outcome=Outcome.WITHIN,
            measured=0.1498,
            unit=Unit.SHARE,
        ),
        # Just outside, which a tenth of a point would write as the top
        Compared(
            asset=asset,
            figure=share,
            outcome=Outcome.OUTSIDE,
            measured=0.1552,
            unit=Unit.SHARE,
        ),
        Compared(
            asset=asset,
            figure=median,
            outcome=Outcome.NOT_PUBLISHED,
            measured=None,
            unit=Unit.POUNDS,
        ),
        Compared(
            asset=asset,
            figure=median,
            outcome=Outcome.WITHIN,
            measured=530_000.0,
            unit=None,
        ),
    ]

    table = read(drawn=mo.md(compared_table(compared=rows)))

    allowed = "<td>14.50% to 15.50%</td>"
    assert f"<td>15.00%</td><td>14.98%</td>{allowed}<td>within</td>" in table
    assert f"<td>15.00%</td><td>15.52%</td>{allowed}<td>outside</td>" in table
    assert "<td>£530,000</td><td>—</td><td>£527,350 to £532,650</td>" in table
    # A number of no unit as the declaration writes it
    assert "<td>530,000</td><td>530,000</td><td>527,350 to 532,650</td>" in table


def test_each_source_is_quoted_once_with_its_address() -> None:
    rows = compared(exported=NOTHING, snapshot=SNAPSHOT, declarations=DECLARATIONS)

    quoted = quotes_text(compared=rows)

    sources = {figure.source for _, figure in FIGURES}
    quotes = {figure.quote for _, figure in FIGURES}
    assert quoted.count("<blockquote>") == len(quotes)
    assert all(f'<a href="{source}">' in quoted for source in sources)


def test_a_table_view_writes_each_measure_by_its_unit() -> None:
    frame = pl.DataFrame(
        {"band": ["£1 to £1,000"], "sales": [1200], "share": [0.25], "mean": [1500.5]}
    )

    drawn = table_view(
        frame=frame,
        title="The numbers",
        units={"sales": Unit.COUNT, "share": Unit.SHARE, "mean": Unit.POUNDS},
    )

    text = read(drawn=drawn)
    assert "The numbers" in text
    assert "<td>£1 to £1,000</td><td>1,200</td><td>25.0%</td><td>£1,500</td>" in text


def test_a_table_view_writes_tenths_and_a_dash_for_no_value() -> None:
    frame = pl.DataFrame(
        {"place": ["Q1", "Q2"], "years": [73.25, None]},
        schema={"place": pl.String, "years": pl.Float64},
    )

    text = read(
        drawn=table_view(frame=frame, title="Years", units={"years": Unit.TENTHS})
    )

    assert "<td>Q1</td><td>73.2</td>" in text
    assert "<td>Q2</td><td>—</td>" in text


def test_a_table_view_rounds_a_count_of_fractions_as_a_tooltip_does() -> None:
    # As DfT's adjusted severity counts a collision by its chance of being
    # serious, so a month's count is seldom whole
    frame = pl.DataFrame({"month": ["May", "June"], "collisions": [1_999.7, 2_000.3]})

    drawn = table_view(
        frame=frame, title="Each month", units={"collisions": Unit.COUNT}
    )

    text = read(drawn=drawn)
    assert "<td>May</td><td>2,000</td>" in text
    assert "<td>June</td><td>2,000</td>" in text
    assert "1,999" not in text


def test_numbers_are_written_as_people_read_them() -> None:
    assert pounds(value=290_500.4) == "£290,500"
    # A sum below nothing with its sign before the pound
    assert pounds(value=-301_200_000_000.0) == "-£301,200,000,000"
    assert whole(value=1_234_567) == "1,234,567"
    assert percent(value=0.0732) == "7.3%"
    assert tenths(value=1_234.56) == "1,234.6"
    assert fine_percent(value=0.1552) == "15.52%"
    assert figure_text(value=290_500.0) == "290,500"
    assert figure_text(value=0.149779) == "0.1498"
    # Never in powers of ten, as four significant digits would write it
    assert figure_text(value=104_153.742) == "104,154"
    assert times(value=2.8134) == "2.8 times"
    assert month_text(month=date(2026, 11, 1)) == "November 2026"


def test_a_table_view_writes_a_rate_tenths_and_points() -> None:
    # Points to hundredths, as the ONS gives what a group adds to a rate
    frame = pl.DataFrame({"rate": [0.036], "index": [103.44], "points": [3.704]})

    drawn = table_view(
        frame=frame,
        title="Rates",
        units={"rate": Unit.SHARE, "index": Unit.TENTHS, "points": Unit.POINTS},
    )

    assert "<td>3.6%</td><td>103.4</td><td>3.70</td>" in read(drawn=drawn)
    assert hundredths(value=-0.054) == "-0.05"


def test_a_table_view_writes_a_policy_rate_to_hundredths() -> None:
    frame = pl.DataFrame({"rate": [0.0525, 0.0025]})

    drawn = table_view(frame=frame, title="Rates", units={"rate": Unit.FINE_SHARE})

    text = read(drawn=drawn)
    assert "<td>5.25%</td>" in text
    assert "<td>0.25%</td>" in text


@pytest.mark.parametrize(
    ("value", "written"), [(0, "0 months"), (1, "1 month"), (1_200, "1,200 months")]
)
def test_a_count_of_one_is_written_with_its_noun_as_it_is_of_one(
    value: int, written: str
) -> None:
    assert count_of(value=value, noun="month") == written


@pytest.mark.parametrize(
    ("noun", "nouns"), [("country", "countries"), ("day", "days"), ("force", "forces")]
)
def test_a_noun_s_plural_is_as_people_write_it(noun: str, nouns: str) -> None:
    assert plural(noun=noun) == nouns
    assert count_of(value=1, noun=noun) == f"1 {noun}"
    assert count_of(value=2, noun=noun) == f"2 {nouns}"

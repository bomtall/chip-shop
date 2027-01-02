from typing import TYPE_CHECKING

import pytest

from fryer.clean.sheet_periods import id_headers, period_of
from fryer.core.clock import FrozenClock
from fryer.core.golden import GOLDEN
from fryer.core.graph import load_graph
from fryer.core.keys import expected_keys
from fryer.core.period_marks import declared_marks
from fryer.core.quarter_cells import quarter_cells_of
from fryer.core.sheet_layout import (
    MONTH_NAMED,
    PERIOD,
    PERIOD_MONTH,
    after_periods_of,
    layout_of,
    month_periods_of,
    period_cells_of,
    period_columns_of,
    revision_marks_of,
)
from tests.clean.sheet_tables import read_sheet_table
from tests.examples.golden import (
    AFTER_EVERY_KEY,
    ASSETS,
    DATASETS,
    EXAMPLES,
    SOURCED,
    STALE,
    built,
    collected,
    declaration,
    declared_source,
    declared_table,
    every_key,
    example_keys,
    fixtures,
    golden_text,
    offered,
    read_golden,
)
from tests.examples.zipped import served

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.period_marks import PeriodMark
    from fryer.core.sheet_layout import MonthPeriods

KEYS = [(asset, key) for asset in ASSETS for key in example_keys(asset=asset)]


def test_every_dataset_that_fetches_has_an_example() -> None:
    graph = load_graph(directory=DATASETS)

    fetched = [
        name for name, each in graph.declarations.items() if each.source is not None
    ]

    assert sorted(fetched) == SOURCED


def test_every_dataset_has_an_example() -> None:
    # Only an example's golden can declare a change to a dataset's output, so
    # a dataset without one could change unseen
    graph = load_graph(directory=DATASETS)

    assert sorted(graph.declarations) == ASSETS


@pytest.mark.parametrize("asset", ASSETS)
def test_each_fixture_key_is_a_key_of_its_asset(asset: str) -> None:
    listing = expected_keys(
        graph=load_graph(directory=DATASETS),
        clock=FrozenClock(at=AFTER_EVERY_KEY),
        discovered=offered(),
    )

    keys = {each.key for each in listing[asset]}
    assert example_keys(asset=asset)
    assert set(example_keys(asset=asset)) <= keys


@pytest.mark.parametrize("asset", ASSETS)
def test_a_golden_lists_each_key_of_its_fixture(asset: str) -> None:
    listed = list(read_golden(asset=asset).content)

    path = EXAMPLES / asset / GOLDEN
    assert listed == example_keys(asset=asset), f"{path} {STALE}"


@pytest.mark.parametrize("asset", ASSETS)
def test_a_golden_is_written_as_regenerating_writes_it(asset: str) -> None:
    golden = read_golden(asset=asset)

    path = EXAMPLES / asset / GOLDEN
    written = path.read_text(encoding="utf-8")
    assert written == golden_text(golden=golden), f"{path} {STALE}"


@pytest.mark.parametrize(("asset", "key"), KEYS)
def test_each_key_of_an_example_builds_to_its_golden_hash(
    tmp_path: Path, asset: str, key: str
) -> None:
    content = built(asset=asset, key=key, location=tmp_path)

    path = EXAMPLES / asset / GOLDEN
    assert content == read_golden(asset=asset).content[key], f"{path} {STALE}"


@pytest.mark.parametrize("asset", SOURCED)
def test_an_example_shows_every_code_of_every_mapped_column(asset: str) -> None:
    table = declaration(asset=asset).table
    assert table is not None
    built = every_key(asset=asset)

    for name, column in table.columns.items():
        if column.map is not None:
            assert set(built[name].drop_nulls()) == set(column.map.values()), name


def _kept(*, asset: str) -> list[PeriodMark]:
    # The marks of its periods an example's table keeps, each in its column
    table = declaration(asset=asset).table
    return [] if table is None else declared_marks(table=table)


# The examples whose tables keep their periods' marks, by their headers and
# by their cells, but the visits by quarter, whose figures' own cells give the
# revision's mark too, which a test of their own holds
MARKED = [
    asset
    for asset in SOURCED
    if _kept(asset=asset) and not revision_marks_of(source=declared_source(asset=asset))
]
HEADED = [
    asset for asset in MARKED if period_columns_of(source=declared_source(asset=asset))
]
# And those whose cells of quarters give the marks in round brackets, as the
# ONS's workforce jobs write (r), which a test of their own holds
QUARTERED = [
    asset
    for asset in MARKED
    if quarter_cells_of(source=declared_source(asset=asset)) is not None
]
CELLED = [asset for asset in MARKED if asset not in HEADED and asset not in QUARTERED]
# The tables whose sheet's shorthand defines the revision's mark, but whose
# periods give it nowhere now, each keeping the mark a release may write, so
# its fixture heads no period with it, as its real sheet heads none
DEFINED = [
    "dft.bus_journeys_by_local_authority",
    "dft.concessionary_bus_journeys_by_local_authority",
    "dft.concessionary_travel_passes_by_authority",
    "dft.local_a_road_speeds_by_combined_authority",
    "dft.local_a_road_speeds_by_local_authority",
    "dft.local_a_road_speeds_by_transport_body",
    "dft.older_concessionary_passes_per_hundred_eligible_people_by_authority",
    "dft.strategic_road_speeds_by_road",
    "dft.strategic_road_speeds_by_transport_body",
]


def test_the_examples_that_keep_their_periods_marks() -> None:
    # Each declaration of main's that reads a source that writes [r] or [p]
    # after a period, or whose sheet or workbook defines either, as the
    # surveys' files of it, downloaded from 2026-12-28 to 2027-01-01, do
    assert HEADED == [
        "dft.air_freight_by_airport",
        "dft.air_freight_by_service",
        "dft.air_transport_movements_by_airport",
        "dft.air_transport_movements_by_service",
        "dft.bus_journeys_by_local_authority",
        "dft.concessionary_bus_journeys_by_local_authority",
        "dft.concessionary_travel_passes_by_authority",
        "dft.local_a_road_speeds_by_combined_authority",
        "dft.local_a_road_speeds_by_local_authority",
        "dft.local_a_road_speeds_by_transport_body",
        "dft.older_concessionary_passes_per_hundred_eligible_people_by_authority",
        "dft.strategic_road_speeds_by_road",
        "dft.strategic_road_speeds_by_transport_body",
        "dft.terminal_passengers_by_airport",
        "dft.terminal_passengers_by_service",
        "home_office.foreign_national_offender_returns_by_nationality",
        "mhclg.dwelling_stock_by_local_authority",
        "mhclg.net_additional_dwellings_by_combined_authority",
        "mhclg.net_additional_dwellings_by_local_authority",
        "mhclg.net_housing_supply_by_component",
    ]
    assert set(DEFINED) <= set(HEADED)
    assert CELLED == [
        "dft.air_traffic_at_uk_airports",
        "ons.average_house_prices",
        "ons.house_price_annual_change",
        "ons.house_price_annual_change_cash_and_mortgage",
        "ons.house_price_annual_change_first_time_and_former_owner",
        "ons.house_price_annual_change_new_and_pre_owned",
        "ons.house_price_index",
        "ons.house_price_monthly_change",
        "ons.house_prices_cash_and_mortgage",
        "ons.house_prices_first_time_and_former_owner",
        "ons.house_prices_new_and_pre_owned",
    ]
    assert QUARTERED == [
        "ons.employee_jobs_by_industry_not_seasonally_adjusted",
        "ons.employee_jobs_by_industry_seasonally_adjusted",
        "ons.self_employment_jobs_by_industry_not_seasonally_adjusted",
        "ons.self_employment_jobs_by_industry_seasonally_adjusted",
        "ons.workforce_jobs",
        "ons.workforce_jobs_by_industry_not_seasonally_adjusted",
        "ons.workforce_jobs_by_industry_seasonally_adjusted",
    ]


def _headed_as(*, row: dict[str, object], months: MonthPeriods | None) -> str:
    # A built row's period as its header cell writes it, less its notes: a
    # period of the second kind, as year ending September 2026, by its words,
    # its month and its year, as params.month_periods reads it, and any other
    # as it is built
    if months is not None and row[MONTH_NAMED]:
        return f"{months.words}{row[PERIOD_MONTH]} {row[PERIOD]}"
    return str(row[PERIOD])


@pytest.mark.parametrize("asset", HEADED)
def test_an_example_flags_every_figure_of_a_period_its_header_marks(
    tmp_path: Path, asset: str
) -> None:
    # True in a mark's column for every figure of a period whose header cell
    # gives the mark among its notes, and false for every other, each mark the
    # table keeps given by a header of its fixture where the real sheet gives
    # it, and none where its sheet's shorthand alone defines it
    source = declared_source(asset=asset)
    starts = after_periods_of(source=source) or ()
    months = month_periods_of(source=source)
    ids = id_headers(table=declared_table(asset=asset))
    for key, raw in fixtures(asset=asset).items():
        header = read_sheet_table(
            path=served(raw=raw, into=tmp_path), layout=layout_of(source=source)
        ).collect_schema()
        headed = {
            period_of(text=name, holder=asset): name
            for name in header
            if name not in ids and not name.startswith(starts)
        }
        built = collected(asset=asset, key=key, raw=raw)
        periods = [
            _headed_as(row=row, months=months) for row in built.iter_rows(named=True)
        ]
        for mark in _kept(asset=asset):
            marked = [mark.note in headed[period] for period in periods]
            assert built[mark.column].to_list() == marked, mark.note
            assert any(marked) == (asset not in DEFINED), mark.note


@pytest.mark.parametrize("asset", CELLED)
def test_an_example_flags_every_figure_of_a_period_its_cell_marks(
    tmp_path: Path, asset: str
) -> None:
    # True in a mark's column for every row whose cell of periods gives the
    # mark among its notes, and false for every other, in the sheet's order,
    # its fixture giving a mark the table keeps, as the real sheet does. Not
    # each of them, as the House Price Index's tables of new and pre-owned
    # homes give [note 5] where its others give [p]
    source = declared_source(asset=asset)
    column = period_cells_of(source=source)
    assert column is not None
    names = declared_table(asset=asset).read_names()[column]
    for key, raw in fixtures(asset=asset).items():
        read = read_sheet_table(
            path=served(raw=raw, into=tmp_path), layout=layout_of(source=source)
        ).collect()
        cells = next(read[name] for name in names if name in read.columns)
        built = collected(asset=asset, key=key, raw=raw)
        kept = _kept(asset=asset)
        for mark in kept:
            marked = [mark.note in cell for cell in cells]
            assert built[mark.column].to_list() == marked, mark.note
        assert any(built[mark.column].any() for mark in kept)

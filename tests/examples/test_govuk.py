import csv
import io
import shutil
from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.clean.across_sheets import read_sheets
from fryer.clean.error import CleanError
from fryer.clean.sheet_periods import id_headers, period_of
from fryer.core.declaration import REPEAT, DType
from fryer.core.fetch_pattern import FetchPattern
from fryer.core.part_years import (
    LAST_QUARTER,
    PART_YEAR,
    PART_YEAR_COLUMNS,
    keeps_part_years,
)
from fryer.core.period_marks import MARKED_PROVISIONAL, declared_marks
from fryer.core.release_names import FILENAME_DATE
from fryer.core.sheet_layout import (
    AFTER_PERIODS,
    BEFORE_PERIODS,
    FIGURE_COMMAS,
    GAP,
    GROUP_MEMBERS,
    GROUP_NAME,
    GROUP_NAMED_BY,
    GROUP_ROWS,
    GROUP_ROWS_BY,
    HEADER,
    KEYLESS_ROWS,
    KEYLESS_SUBTOTALS,
    MARKED_REVISED,
    MONTH_NAMED,
    MONTH_PERIODS,
    PERIOD,
    PERIOD_MONTH,
    REVISION_MARKS,
    ROWS_ELSEWHERE,
    ROWS_ELSEWHERE_BY,
    SHEET,
    VALUE,
    after_periods_of,
    before_periods_of,
    cell_at,
    group_rows_of,
    layout_of,
    month_periods_of,
    period_columns_of,
    reads_as,
    rows_elsewhere_of,
)
from fryer.core.sheet_set import (
    SHEETS,
    SHEETS_KEYED_BY,
    SHEETS_PASSED_OVER,
    layouts_of,
    sheet_set_of,
)
from fryer.core.vocabulary import ColumnKind
from fryer.core.workbook import WorkbookFormat, open_workbook
from fryer.fetch.http_file import MEDIA_TYPE
from fryer.fetch.named_file import FILENAME_PREFIX, FILENAME_SUFFIX, MONTHS_BACK
from fryer.validate.validator import ValidatorName
from tests.clean.sheet_tables import read_sheet_table
from tests.clean.visits import MEDIA_TYPES
from tests.examples.golden import (
    ASSETS,
    build,
    declaration,
    declared_source,
    declared_table,
    every_key,
    fixtures,
    read_golden,
)
from tests.examples.zipped import served

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from fryer.core.declaration import Column


def _fetched_by(*, pattern: FetchPattern) -> list[str]:
    return [
        asset
        for asset in ASSETS
        if (source := declaration(asset=asset).source) is not None
        and source.fetch == pattern
    ]


GOVUK = _fetched_by(pattern=FetchPattern.GOVUK_ATTACHMENT)
WORKBOOKS = _fetched_by(pattern=FetchPattern.GOVUK_SPREADSHEET)
KEY = "all"
SITE = "https://www.gov.uk/"
CONTENT_API = f"{SITE}api/content/"
BOM = b"\xef\xbb\xbf"
CRLF = b"\r\n"
# Each fuel's two tables: by region, then by strategic authority
FUELS = [
    (
        "desnz.electricity_consumption_by_region",
        "desnz.electricity_consumption_by_strategic_authority",
    ),
    (
        "desnz.gas_consumption_by_region",
        "desnz.gas_consumption_by_strategic_authority",
    ),
]
ENERGY = [asset for tables in FUELS for asset in tables]
BY_REGION = FUELS[0][0]
# Before the measures: the year, the area's code and its name
AREA = 3
# No GSS entity code has 99 after its letter, and an area of no GSS code is
# named for what it is, so no fixture area is real
FAKE_CODE = "99"
FAKE_NAME = "Synthetic"
# What each Defra fixture names, every one invented
FAKE_THING = {
    "defra.straights_feed_prices": "feedstuff",
    "defra.wholesale_fruit_and_vegetable_prices": "item",
}
FAKE_PREFIX = "synthetic_"
# How each file is written: a byte order mark first or not, and how it ends
# each line
WRITTEN = {
    **dict.fromkeys(ENERGY, (b"", CRLF)),
    "defra.straights_feed_prices": (BOM, CRLF),
    "defra.wholesale_fruit_and_vegetable_prices": (b"", b"\n"),
}


def _rows(*, asset: str) -> list[list[str]]:
    text = fixtures(asset=asset)[KEY].read_bytes().decode("utf-8-sig")
    return list(csv.reader(io.StringIO(text, newline="")))


def test_the_six_datasets_a_govuk_page_attaches() -> None:
    assert GOVUK == [
        "defra.straights_feed_prices",
        "defra.wholesale_fruit_and_vegetable_prices",
        "desnz.electricity_consumption_by_region",
        "desnz.electricity_consumption_by_strategic_authority",
        "desnz.gas_consumption_by_region",
        "desnz.gas_consumption_by_strategic_authority",
    ]


def test_the_one_hundred_and_forty_one_workbooks_a_govuk_page_attaches() -> None:
    assert WORKBOOKS == [
        "dcms.museum_and_gallery_visits_monthly",
        "dcms.museum_and_gallery_visits_quarterly",
        "defra.agri_environment_area_by_action",
        "defra.bat_populations",
        "defra.eating_out_purchases_by_volume",
        "defra.eating_out_purchases_by_volume_and_region",
        "defra.eating_out_purchases_by_weight",
        "defra.eating_out_purchases_by_weight_and_region",
        "defra.farm_holdings_by_region",
        "defra.farmed_area_by_region",
        "defra.food_and_drink_expenditure",
        "defra.food_and_drink_expenditure_by_region",
        "defra.household_egg_purchases",
        "defra.household_egg_purchases_by_region",
        "defra.household_purchases_by_volume",
        "defra.household_purchases_by_volume_and_region",
        "defra.household_purchases_by_weight",
        "defra.household_purchases_by_weight_and_region",
        "defra.wild_bird_populations",
        "desnz.consumer_fuel_price_indices_monthly",
        "desnz.energy_supplier_switching_quarterly",
        "desnz.eu_diesel_prices_monthly",
        "desnz.eu_domestic_electricity_prices_annual",
        "desnz.eu_non_domestic_electricity_prices_annual",
        "desnz.household_energy_expenditure",
        "desnz.industrial_fuel_price_indices_quarterly",
        "desnz.non_domestic_fuel_prices_quarterly",
        "desnz.petroleum_product_prices_monthly",
        "desnz.power_producer_fuel_prices_quarterly",
        "dft.air_freight_at_summary_airports",
        "dft.air_freight_by_airport",
        "dft.air_freight_by_service",
        "dft.air_traffic_at_uk_airports",
        "dft.air_transport_movements_at_summary_airports",
        "dft.air_transport_movements_by_airport",
        "dft.air_transport_movements_by_service",
        "dft.bus_journeys_by_local_authority",
        "dft.bus_journeys_by_region",
        "dft.concessionary_bus_journeys_by_local_authority",
        "dft.concessionary_travel_passes_by_authority",
        "dft.local_a_road_speeds_by_combined_authority",
        "dft.local_a_road_speeds_by_local_authority",
        "dft.local_a_road_speeds_by_transport_body",
        "dft.local_bus_fares_index_quarterly",
        "dft.major_port_tonnage_by_quarter",
        "dft.major_port_tonnage_inwards_by_quarter",
        "dft.major_port_tonnage_outwards_by_quarter",
        "dft.major_port_units_by_quarter",
        "dft.major_port_units_inwards_by_quarter",
        "dft.major_port_units_outwards_by_quarter",
        "dft.older_concessionary_passes_per_hundred_eligible_people_by_authority",
        "dft.port_freight_by_port_route_and_cargo",
        "dft.public_ev_chargers_by_region",
        "dft.public_ev_charging_devices_by_local_authority",
        "dft.public_ev_charging_devices_per_100000_people_by_local_authority",
        "dft.road_goods_lifted_by_commodity",
        "dft.road_goods_moved_by_commodity",
        "dft.road_transport_petroleum_consumption",
        "dft.strategic_road_speeds_by_road",
        "dft.strategic_road_speeds_by_transport_body",
        "dft.terminal_passengers_at_summary_airports",
        "dft.terminal_passengers_by_airport",
        "dft.terminal_passengers_by_service",
        "dft.transport_greenhouse_gas_emissions_by_end_user",
        "dft.transport_greenhouse_gas_emissions_by_industry",
        "dft.transport_greenhouse_gas_emissions_by_source",
        "dft.transport_share_of_domestic_greenhouse_gas_emissions",
        "home_office.actions_against_sponsors",
        "home_office.asylum_age_assessments",
        "home_office.asylum_appeal_success_rate",
        "home_office.asylum_appeals",
        "home_office.asylum_claimants_by_age",
        "home_office.asylum_claimants_by_nationality",
        "home_office.asylum_claimants_by_prior_route_by_year",
        "home_office.asylum_claims",
        "home_office.asylum_claims_awaiting_decision",
        "home_office.asylum_claims_by_prior_route",
        "home_office.asylum_grants_by_type",
        "home_office.asylum_initial_decisions",
        "home_office.asylum_initial_decisions_on_children",
        "home_office.asylum_section_4_support_grants",
        "home_office.asylum_summary",
        "home_office.asylum_summary_rates",
        "home_office.asylum_support_by_accommodation",
        "home_office.asylum_support_by_group_type",
        "home_office.british_citizenship_by_route",
        "home_office.british_citizenship_by_year",
        "home_office.british_citizenship_refusals_by_reason",
        "home_office.british_national_overseas_route_by_year",
        "home_office.citizenship_applications",
        "home_office.citizenship_grants",
        "home_office.detention_entries_by_place",
        "home_office.detention_leavers_by_length",
        "home_office.detention_leavers_by_place",
        "home_office.entry_clearance_visas_by_type",
        "home_office.extension_grant_rates_by_category",
        "home_office.extension_grants_by_category",
        "home_office.extension_grants_by_previous_category",
        "home_office.foreign_national_offender_returns_by_nationality",
        "home_office.illegal_entry_arrivals_by_method",
        "home_office.other_british_nationality_grants_by_year",
        "home_office.people_in_detention_by_place",
        "home_office.people_offered_safe_and_legal_routes_by_route",
        "home_office.people_resettled_by_scheme_and_age",
        "home_office.refugee_family_reunion_visas_by_age",
        "home_office.refugee_family_reunion_visas_by_nationality",
        "home_office.same_category_extension_grants",
        "home_office.same_category_share_of_extension_grants",
        "home_office.settlement_grants_by_category",
        "home_office.settlement_grants_by_nationality",
        "home_office.settlement_grants_to_partners",
        "home_office.small_boat_arrivals_by_age_and_sex",
        "home_office.small_boat_arrivals_by_nationality",
        "home_office.sponsor_licence_applications",
        "home_office.ukraine_visa_schemes_by_quarter",
        "home_office.ukraine_visa_schemes_by_year",
        "home_office.unaccompanied_children_asylum_grant_rate",
        "home_office.unaccompanied_children_share_of_asylum_claimants",
        "mhclg.affordable_homes_by_tenure",
        "mhclg.affordable_homes_by_tenure_and_funding_stream",
        "mhclg.council_dwelling_stock_by_local_authority",
        "mhclg.council_tax_receipts_by_year",
        "mhclg.council_tax_support_claimants_by_local_authority",
        "mhclg.council_tax_support_pensioner_claimants_by_local_authority",
        "mhclg.council_tax_support_working_age_claimants_by_local_authority",
        "mhclg.dwelling_stock_by_local_authority",
        "mhclg.dwellings_started_and_completed_by_quarter",
        "mhclg.fire_incidents_by_authority",
        "mhclg.fire_incidents_by_nation",
        "mhclg.fire_response_times",
        "mhclg.households_on_housing_registers_by_local_authority",
        "mhclg.households_on_housing_registers_by_region",
        "mhclg.long_term_vacant_dwellings_by_local_authority",
        "mhclg.net_additional_dwellings_by_combined_authority",
        "mhclg.net_additional_dwellings_by_local_authority",
        "mhclg.net_housing_supply_by_component",
        "mhclg.people_sleeping_rough_by_local_authority",
        "mhclg.planning_quality_county_decisions",
        "mhclg.planning_quality_major_decisions",
        "mhclg.planning_quality_non_major_decisions",
        "mhclg.vacant_dwellings_by_local_authority",
    ]


@pytest.mark.parametrize("asset", GOVUK + WORKBOOKS)
def test_each_reads_the_page_its_terms_are_on(asset: str) -> None:
    # The Content API's item of the page, so the file is found where the
    # licence it is under is stated
    source = declared_source(asset=asset)

    assert source.url == source.terms.replace(SITE, CONTENT_API, 1)
    assert source.url.startswith(CONTENT_API)


@pytest.mark.parametrize(("region", "authority"), FUELS)
def test_each_fuel_declares_its_two_tables_alike_but_for_their_areas(
    region: str, authority: str
) -> None:
    # A copy in each declaration, as a declaration cannot leave its columns to
    # its pattern; so a change to one is made to the other
    tables = [declared_table(asset=asset) for asset in (region, authority)]
    sources = [declared_source(asset=asset) for asset in (region, authority)]
    measures = [list(table.columns.items())[AREA:] for table in tables]

    assert measures[0] == measures[1]
    assert sources[0].model_dump(exclude={"params"}) == sources[1].model_dump(
        exclude={"params"}
    )
    assert declaration(asset=region).keys == declaration(asset=authority).keys


def test_a_measure_both_fuels_have_is_declared_alike_but_for_its_bounds() -> None:
    # A home's gas meter uses several times what its electricity meter does
    electricity, gas = (declared_table(asset=region).columns for region, _ in FUELS)
    shared = [name for name in gas if name in electricity][AREA:]

    assert shared == list(gas)[AREA:]
    for name in shared:
        assert electricity[name].model_dump(exclude={"bounds"}) == gas[name].model_dump(
            exclude={"bounds"}
        ), name


@pytest.mark.parametrize("asset", ENERGY)
def test_no_area_of_an_energy_fixture_is_real(asset: str) -> None:
    built = every_key(asset=asset)
    code, name = list(declared_table(asset=asset).columns)[1:AREA]

    assert all(each.startswith(FAKE_NAME) for each in built[name])
    assert all(each[1:3] == FAKE_CODE or FAKE_NAME in each for each in built[code])


@pytest.mark.parametrize(("asset", "column"), FAKE_THING.items())
def test_nothing_a_defra_fixture_prices_is_real(asset: str, column: str) -> None:
    built = every_key(asset=asset)

    assert all(each.startswith(FAKE_PREFIX) for each in built[column])


@pytest.mark.parametrize("asset", GOVUK)
def test_each_fixture_is_written_as_its_source_writes_it(asset: str) -> None:
    # Headed as declared, nothing quoted, each line ended as the source ends
    # its lines, after a byte order mark where the source writes one
    raw = fixtures(asset=asset)[KEY].read_bytes()
    mark, ending = WRITTEN[asset]
    header = raw.removeprefix(mark).partition(ending)[0].decode("utf-8")

    assert raw.startswith(mark)
    assert raw.endswith(ending)
    assert raw.count(b"\n") == raw.count(ending)
    assert b'"' not in raw
    assert header.split(",") == list(
        declared_table(asset=asset).source_names().values()
    )


def test_an_empty_field_is_null_and_a_whole_number_reads_as_a_float() -> None:
    # As the energy tables leave a measure they have not got, and write a whole
    # number in a column of fractions without its point
    header, *rows = _rows(asset=BY_REGION)
    built = every_key(asset=BY_REGION)

    for name, source_name in declared_table(asset=BY_REGION).source_names().items():
        at = header.index(source_name)
        assert built[name].null_count() == [row[at] for row in rows].count(""), name
    at = header.index("Domestic_mean_consumption_kWh_per_household")
    assert rows[0][at] == "3511"
    assert built["domestic_mean_consumption_kwh_per_household"][0] == float(rows[0][at])


@pytest.mark.parametrize("asset", GOVUK)
def test_a_change_to_one_price_or_measure_changes_the_hash(
    tmp_path: Path, asset: str
) -> None:
    raw = fixtures(asset=asset)[KEY]
    mark, ending = WRITTEN[asset]
    header, first, *rest = raw.read_bytes().removeprefix(mark).split(ending)
    table = declared_table(asset=asset)
    floats = [
        header.split(b",").index(source.encode("utf-8"))
        for name, source in table.source_names().items()
        if table.columns[name].dtype == DType.F64
    ]
    fields = first.split(b",")
    column = next(at for at in floats if fields[at])
    fields[column] = str(float(fields[column]) + 1).encode("utf-8")
    changed = tmp_path / raw.name
    changed.write_bytes(mark + ending.join([header, b",".join(fields), *rest]))

    content = build(asset=asset, key=KEY, raw=changed, location=tmp_path / "store")

    assert content != read_golden(asset=asset).content[KEY]


# The tables of a quarter a row, which keep it as Q1 to Q4 however each writes
# it; DCMS's visits by quarter are a column a quarter, as each is headed
QUARTERLY = [
    asset
    for asset in WORKBOOKS
    if asset.endswith("_quarterly")
    and not period_columns_of(source=declared_source(asset=asset))
]
QUARTERS = {"Q1", "Q2", "Q3", "Q4"}
# The tables of a column a country of the European Union, which declare each
# country alike
EU = [asset for asset in WORKBOOKS if asset.startswith("desnz.eu_")]
COUNTRIES = [
    "austria",
    "belgium",
    "denmark",
    "finland",
    "france",
    "germany",
    "greece",
    "ireland",
    "italy",
    "luxembourg",
    "netherlands",
    "portugal",
    "spain",
    "sweden",
    "bulgaria",
    "croatia",
    "cyprus",
    "czechia",
    "estonia",
    "hungary",
    "latvia",
    "lithuania",
    "malta",
    "poland",
    "romania",
    "slovakia",
    "slovenia",
]
# The table's sheet in each XLSX fixture, after its contents sheet; an ODS
# fixture's every sheet is in its content
TABLE_SHEET = "xl/worksheets/sheet2.xml"
ODS_CONTENT = "content.xml"
ODS_MIMETYPE = "mimetype"
ODS_REPEATED = 'table:number-rows-repeated="'
ODS_COLUMNS = 'table:number-columns-repeated="'
ODS_VALUE = 'office:value="'
# What each DfT, Defra, DCMS and MHCLG workbook's fixture names, by each column
# that names a place, every one invented
FAKE_NAMED = {
    "dcms.museum_and_gallery_visits_monthly": ("museum", "museum_group"),
    "dcms.museum_and_gallery_visits_quarterly": ("museum", "museum_group"),
    "defra.agri_environment_area_by_action": ("action",),
    "defra.farm_holdings_by_region": ("region",),
    "defra.farmed_area_by_region": ("region",),
    "defra.wild_bird_populations": ("group",),
    "dft.air_freight_at_summary_airports": ("airport",),
    "dft.air_freight_by_airport": ("airport",),
    "dft.air_transport_movements_at_summary_airports": ("airport",),
    "dft.air_transport_movements_by_airport": ("airport",),
    "dft.bus_journeys_by_local_authority": ("area_name",),
    "dft.concessionary_bus_journeys_by_local_authority": ("area_name",),
    "dft.concessionary_travel_passes_by_authority": ("region", "authority"),
    "dft.local_a_road_speeds_by_combined_authority": ("combined_authority",),
    "dft.local_a_road_speeds_by_local_authority": ("area_name",),
    "dft.local_a_road_speeds_by_transport_body": ("transport_body",),
    "dft.major_port_tonnage_by_quarter": ("port",),
    "dft.major_port_tonnage_inwards_by_quarter": ("port",),
    "dft.major_port_tonnage_outwards_by_quarter": ("port",),
    "dft.major_port_units_by_quarter": ("port",),
    "dft.major_port_units_inwards_by_quarter": ("port",),
    "dft.major_port_units_outwards_by_quarter": ("port",),
    "dft.older_concessionary_passes_per_hundred_eligible_people_by_authority": (
        "region",
        "authority",
    ),
    "dft.port_freight_by_port_route_and_cargo": ("port",),
    "dft.public_ev_chargers_by_region": ("area_name",),
    "dft.public_ev_charging_devices_by_local_authority": ("area_name",),
    "dft.public_ev_charging_devices_per_100000_people_by_local_authority": (
        "area_name",
    ),
    "dft.strategic_road_speeds_by_road": ("road",),
    "dft.strategic_road_speeds_by_transport_body": ("transport_body",),
    "dft.terminal_passengers_at_summary_airports": ("airport",),
    "dft.terminal_passengers_by_airport": ("airport",),
    "mhclg.council_dwelling_stock_by_local_authority": (
        "local_authority",
        "district_2025",
        "region",
        "country",
    ),
    "mhclg.council_tax_support_claimants_by_local_authority": ("area_name",),
    "mhclg.council_tax_support_pensioner_claimants_by_local_authority": ("area_name",),
    "mhclg.council_tax_support_working_age_claimants_by_local_authority": (
        "area_name",
    ),
    "mhclg.dwelling_stock_by_local_authority": ("area_name",),
    "mhclg.households_on_housing_registers_by_local_authority": (
        "local_authority",
        "district_2025",
        "region",
        "country",
    ),
    "mhclg.households_on_housing_registers_by_region": ("region", "country"),
    "mhclg.long_term_vacant_dwellings_by_local_authority": ("area_name",),
    "mhclg.net_additional_dwellings_by_combined_authority": ("area_name",),
    "mhclg.net_additional_dwellings_by_local_authority": ("area_name",),
    "mhclg.people_sleeping_rough_by_local_authority": ("local_authority", "region"),
    "mhclg.vacant_dwellings_by_local_authority": ("area_name",),
}
# The port freight's table, whose routes are each a region and a country, and
# whose fixture holds two rows with no port that carry nothing, as the real
# sheet's of 2002 do
PORT_FREIGHT = "dft.port_freight_by_port_route_and_cargo"
UNSPECIFIED = "Unspecified"
# The workbooks of places coded by the GSS, and their columns of the codes
CODED = {
    asset: codes
    for asset in WORKBOOKS
    if (
        codes := [
            name
            for name, column in declared_table(asset=asset).columns.items()
            if column.kind == ColumnKind.GSS_CODE
        ]
    )
}
# The tables of a column a period, each read as a row for each period, which
# 16.2f, 16.2i, 16.2j, 16.2k, 16.2l, 16.1k and 16.2p take up
WIDE = [
    asset
    for asset in WORKBOOKS
    if period_columns_of(source=declared_source(asset=asset))
]
# The wide tables whose last period is followed by columns that are no period,
# each known by how it starts, which 16.2i and 16.2p take up, and those of
# them that are the Home Office's summary tables, whose years are followed
# alike
ENDED = [
    asset for asset in WIDE if AFTER_PERIODS in declared_source(asset=asset).params
]
# The wide tables whose first period is preceded by columns that are no
# period, each known by how it reads, which 16.2m takes up: DfT's ENV0101 and
# ENV0201, each first giving the latest year's figure again, headed by the
# year, its share of the total and its changes
BEGUN = [
    asset for asset in WIDE if BEFORE_PERIODS in declared_source(asset=asset).params
]
# The unaccompanied children's share of those claiming asylum, one row of
# Asy_01a, whose change over the latest year the sheet gives as z
UNACCOMPANIED_SHARE = "home_office.unaccompanied_children_share_of_asylum_claimants"
# The wide tables that give periods of a second kind beside their own, which
# 16.2r and 16.2u take up, and those of them that are the Home Office's
# summary tables of calendar years followed alike by the years ending in the
# latest quarter
MONTHS = [
    asset for asset in WIDE if MONTH_PERIODS in declared_source(asset=asset).params
]
SUMMARIES = [
    asset
    for asset in MONTHS
    if declared_source(asset=asset).params[MONTH_PERIODS] == "Year ending %B %Y"
]
# The summary table whose fixture is laid out as December's release could
# give it, its years ending in December, and how it heads the latest
DECEMBER_RELEASE = "home_office.british_citizenship_by_route"
DECEMBER = "December"
# The years of the second kind each fixture gives, those ending in the latest
# quarter, but the frozen tables', as their real sheets are: the appeals', at
# the year ending March 2023, and the Ukraine schemes', at the year ending
# September 2025, whose periods are quarters, so text
LATEST_YEARS = [2025, 2026]
FROZEN_YEARS = {
    "home_office.asylum_appeal_success_rate": [2022, 2023],
    "home_office.asylum_appeals": [2022, 2023],
    "home_office.ukraine_visa_schemes_by_quarter": ["2024", "2025"],
}
# The summary table that gives the two years ending in the latest quarter
# alone, of no calendar year, as its real sheet does
YEARS_ENDING_ALONE = "home_office.foreign_national_offender_returns_by_nationality"
# The summary table whose years ending end its sheet, with no change after
# them, as note 16 of its real sheet says ages may be revised
UNCHANGED = "home_office.small_boat_arrivals_by_age_and_sex"
# The asylum support tables, which head the percentage change % change in the
# latest year, where the other summary tables head it Percentage change in
# the latest year (%), and those of them that give the people on support at
# each month's end, each column a month
SUPPORT = [
    "home_office.asylum_section_4_support_grants",
    "home_office.asylum_support_by_accommodation",
    "home_office.asylum_support_by_group_type",
]
ON_SUPPORT = SUPPORT[1:]
# The Home Office's tables of a row a quarter, each keyed by its quarter first,
# and those of them by nationality, the detailed datasets a pivot table reads
HOME_OFFICE = [
    asset
    for asset in WORKBOOKS
    if asset.startswith("home_office.") and asset not in WIDE
]
BY_NATIONALITY = [
    asset
    for asset in HOME_OFFICE
    if "nationality" in declared_table(asset=asset).columns
]
# The nationality and region of the claims by prior route before 2020, which
# are not counted by nationality, as no other table is
CLAIMS_BY_PRIOR_ROUTE = "home_office.asylum_claims_by_prior_route"
NOT_BY_NATIONALITY = "Total (pre-2020)"
# The detailed datasets whose key is every column but the count and is given
# on more than one row, each row kept and numbered
REPEATING = [asset for asset in HOME_OFFICE if declared_table(asset=asset).repeats_keys]


@pytest.mark.parametrize("asset", QUARTERLY)
def test_each_quarterly_table_keeps_its_quarters_alike(asset: str) -> None:
    table = declared_table(asset=asset)

    assert table.primary_key == ("year", "quarter")
    assert table.columns["quarter"].map is not None
    assert set(table.columns["quarter"].map.values()) == QUARTERS


def test_each_eu_table_declares_a_country_alike() -> None:
    # A copy in each declaration, as a declaration cannot leave its columns to
    # another; so a change to one is made to the others
    first, *rest = (declared_table(asset=asset).columns for asset in EU)

    for columns in rest:
        for country in COUNTRIES:
            assert columns[country] == first[country], country


def _format_of(*, raw: Path, into: Path) -> WorkbookFormat:
    # As fryer tells them apart, of the fixture as it is served
    return open_workbook(data=served(raw=raw, into=into).read_bytes()).format


@pytest.mark.parametrize("asset", WORKBOOKS)
def test_each_workbook_is_named_and_served_as_its_fixture_is_written(
    tmp_path: Path, asset: str
) -> None:
    raw = fixtures(asset=asset)[KEY]
    form = _format_of(raw=raw, into=tmp_path)
    params = declared_source(asset=asset).params

    assert str(params[FILENAME_SUFFIX]).endswith(form)
    assert params[MEDIA_TYPE] == MEDIA_TYPES[form]
    if form == WorkbookFormat.ODS:
        # Ended with a line, as the repo's text files are, which is read past
        mimetype = (raw / ODS_MIMETYPE).read_text(encoding="utf-8")
        assert mimetype == f"{MEDIA_TYPES[form]}\n"


@pytest.mark.parametrize(("asset", "columns"), FAKE_NAMED.items())
def test_nothing_a_workbook_fixture_names_is_real(
    asset: str, columns: tuple[str, ...]
) -> None:
    # Where a place is named, as a total of the rough sleeping names no authority
    built = every_key(asset=asset)

    for column in columns:
        named = built[column].drop_nulls()
        assert all(each.startswith(FAKE_NAME) for each in named), column


def test_no_route_of_the_port_freight_fixture_is_real() -> None:
    built = every_key(asset=PORT_FREIGHT)

    for name in ("region", "country"):
        assert all(
            each.startswith(FAKE_NAME) or each == UNSPECIFIED for each in built[name]
        ), name


def test_the_port_freight_fixtures_rows_with_no_port_are_passed_over(
    tmp_path: Path,
) -> None:
    # Each carrying nothing, as many as its source counts, and every other row
    # built
    source = declared_source(asset=PORT_FREIGHT)
    port = declared_table(asset=PORT_FREIGHT).source_names()["port"]
    read = read_sheet_table(
        path=served(raw=fixtures(asset=PORT_FREIGHT)[KEY], into=tmp_path),
        layout=layout_of(source=source),
    ).collect()
    built = every_key(asset=PORT_FREIGHT)

    assert read[port].null_count() == source.params[KEYLESS_ROWS]
    assert built.height == read.height - read[port].null_count()
    assert built["port"].null_count() == 0


# MHCLG's net additional dwellings, whose fixture leads its districts of each
# kind with a row of their subtotal, which has no code, and gives two
# districts each on two rows of one name and kind, before and after their
# recoding, as the real sheet does
NET_ADDITIONS = "mhclg.net_additional_dwellings_by_local_authority"
RECODED = ("geography_type", "area_name")
RECODED_DISTRICTS = 2


def test_the_net_additions_fixtures_subtotals_are_passed_over_and_summed_again(
    tmp_path: Path,
) -> None:
    # As many as its source counts, each the sum of the districts of its kind,
    # which a reader sums again from the rows built
    source = declared_source(asset=NET_ADDITIONS)
    table = declared_table(asset=NET_ADDITIONS)
    names = table.source_names()
    kinds = table.columns["geography_type"].map
    assert kinds is not None
    read = read_sheet_table(
        path=served(raw=fixtures(asset=NET_ADDITIONS)[KEY], into=tmp_path),
        layout=layout_of(source=source),
    ).collect()
    subtotals = read.filter(pl.col(names["area_code"]).is_null())
    built = every_key(asset=NET_ADDITIONS)
    sums = {
        (kind, period): value
        for kind, period, value in built.group_by("geography_type", PERIOD)
        .agg(pl.col(VALUE).sum())
        .iter_rows()
    }
    periods = [name for name in read.columns if name not in names.values()]

    assert subtotals.height == source.params[KEYLESS_SUBTOTALS]
    assert built["area_code"].null_count() == 0
    for row in subtotals.iter_rows(named=True):
        kind = kinds[row[names["geography_type"]]]
        for header in periods:
            period = period_of(text=header, holder=NET_ADDITIONS)
            assert float(row[header]) == pytest.approx(sums[kind, period]), header


def test_the_net_additions_fixtures_recoded_districts_are_each_their_own_key() -> None:
    # Each of the two on a row of its old code, with figures to a year, and one
    # of its new code, with figures after it, each built under its own code
    built = every_key(asset=NET_ADDITIONS)
    held = built.filter(pl.col(VALUE).is_not_null())
    spans = held.group_by(*RECODED, "area_code").agg(
        first=pl.col(PERIOD).min(), last=pl.col(PERIOD).max()
    )
    recoded = spans.filter(pl.struct(*RECODED).is_duplicated())

    assert recoded.select(RECODED).n_unique() == RECODED_DISTRICTS
    for _, codes in recoded.group_by(*RECODED):
        old, new = codes.sort("first").iter_rows(named=True)
        assert old["last"] < new["first"]


# Where the net additions' codes of no GSS code put 99: the department's own
# after its letter, as A9901, and those before the GSS codes first, as 99AA,
# where no real one has it; and the net additions by combined authority, the
# workbook's sheet LT122_b, whose codes are given alike
NET_ADDITIONS_CODES = {"dclg_code": 1, "former_area_code": 0}
BY_COMBINED_AUTHORITY = "mhclg.net_additional_dwellings_by_combined_authority"


@pytest.mark.parametrize("asset", [NET_ADDITIONS, BY_COMBINED_AUTHORITY])
@pytest.mark.parametrize(("column", "at"), NET_ADDITIONS_CODES.items())
def test_no_other_code_of_a_net_additions_fixture_is_real(
    asset: str, column: str, at: int
) -> None:
    # Each empty for England, the counties, the combined authorities and the
    # like, and fake where given
    codes = every_key(asset=asset)[column].drop_nulls()

    assert not codes.is_empty()
    assert all(each[at : at + len(FAKE_CODE)] == FAKE_CODE for each in codes)


# The params by which LT122_b reads each row with the combined authority it
# is in, which LT_122 does not give
COMBINED_AUTHORITY_ROWS = {
    GROUP_ROWS_BY: "geography_type",
    GROUP_ROWS: "Combined authority",
    GROUP_NAMED_BY: "area_code",
}


def test_the_net_additions_by_combined_authority_are_declared_as_by_district() -> None:
    # Two sheets of one workbook, found alike, whose columns are declared alike
    # but for their bounds and the kinds of area, kept as written, as the
    # owners settled on 2026-12-31 that labels are, where 16.2l keeps them in
    # lower case, and the combined authority each row is read with, which the
    # combined authorities' sheet alone gives; and no row a subtotal with no
    # code
    sources = [
        declared_source(asset=asset) for asset in (NET_ADDITIONS, BY_COMBINED_AUTHORITY)
    ]
    tables = [
        declared_table(asset=asset) for asset in (NET_ADDITIONS, BY_COMBINED_AUTHORITY)
    ]
    kinds = tables[1].columns["geography_type"].map
    assert kinds is not None
    ungrouped = {
        name: column for name, column in tables[1].columns.items() if name != GROUP_NAME
    }
    params = _params_but(asset=BY_COMBINED_AUTHORITY, param=SHEET)

    assert tables[0].model_dump(exclude={"columns", "validators"}) == tables[
        1
    ].model_dump(exclude={"columns", "validators"})
    assert not tables[0].validators
    assert [validator.name for validator in tables[1].validators] == [
        ValidatorName.PARTS_WITHIN_WHOLE
    ]
    assert next(iter(tables[1].columns)) == GROUP_NAME
    _columns_alike_but(
        firsts=tables[0].columns, seconds=ungrouped, unlike=BOUNDS_AND_MAP
    )
    assert all(label == kept for label, kept in kinds.items())
    assert sources[0].model_dump(exclude={"params"}) == sources[1].model_dump(
        exclude={"params"}
    )
    assert KEYLESS_SUBTOTALS not in sources[1].params
    assert {
        name: value for name, value in params.items() if name in COMBINED_AUTHORITY_ROWS
    } == COMBINED_AUTHORITY_ROWS
    # Which districts each combined authority leads is what the sheet is read
    # for, so is not declared
    assert GROUP_MEMBERS not in params
    assert {
        name: value
        for name, value in sources[0].params.items()
        if name not in {SHEET, KEYLESS_SUBTOTALS}
    } == {
        name: value
        for name, value in params.items()
        if name not in COMBINED_AUTHORITY_ROWS
    }


def test_each_area_by_combined_authority_is_read_with_the_one_it_is_in() -> None:
    # Each combined authority with its own code, each district with that of
    # the combined authority above it, and each combined authority's figures
    # the sum of its districts', as a reader sums them again from the rows
    # built
    built = every_key(asset=BY_COMBINED_AUTHORITY)
    authority = pl.col("geography_type") == "Combined authority"
    authorities = built.filter(authority)
    sums = (
        built.filter(~authority)
        .group_by(GROUP_NAME, PERIOD)
        .agg(pl.col(VALUE).sum().alias("summed"))
    )
    summed = authorities.join(sums, on=[GROUP_NAME, PERIOD])

    assert (authorities[GROUP_NAME] == authorities["area_code"]).all()
    assert built[GROUP_NAME].n_unique() == authorities["area_code"].n_unique() > 1
    assert summed.height == authorities.height
    for value, total in summed.select(VALUE, "summed").iter_rows():
        assert value == pytest.approx(total)


@pytest.mark.parametrize(("asset", "codes"), CODED.items())
def test_no_area_code_of_a_workbook_fixture_is_real(
    asset: str, codes: list[str]
) -> None:
    # Where a place is coded, as the rest of England outside London is not
    built = every_key(asset=asset)

    for name in codes:
        coded = built[name].drop_nulls()
        assert all(each[1:3] == FAKE_CODE for each in coded), name


def test_each_home_office_table_keys_by_its_quarter_first_declared_alike() -> None:
    # Written as 2026 Q3 and kept so, a copy in each declaration, as a
    # declaration cannot leave its columns to another; so a change to one is
    # made to the others
    tables = [declared_table(asset=asset) for asset in HOME_OFFICE]

    for table in tables:
        assert table.primary_key[0] == "quarter"
        assert table.columns["quarter"] == tables[0].columns["quarter"]


def test_each_table_by_nationality_declares_its_year_and_place_alike() -> None:
    first, *rest = (declared_table(asset=asset).columns for asset in BY_NATIONALITY)

    for columns in rest:
        for name in ("year", "nationality", "region"):
            assert columns[name] == first[name], name


def test_each_asylum_table_by_claimant_declares_them_alike() -> None:
    # The claims and the decisions on them give the same classifications
    claims, decisions = (
        declared_table(asset=asset).columns
        for asset in (
            "home_office.asylum_claims",
            "home_office.asylum_initial_decisions",
        )
    )

    for name in ("age", "sex", "applicant_type", "uasc"):
        assert claims[name] == decisions[name], name


@pytest.mark.parametrize("asset", BY_NATIONALITY)
def test_no_nationality_or_region_of_a_home_office_fixture_is_real(
    asset: str,
) -> None:
    built = every_key(asset=asset)
    totals = {NOT_BY_NATIONALITY} if asset == CLAIMS_BY_PRIOR_ROUTE else set()

    for name in ("nationality", "region"):
        assert all(
            each.startswith(FAKE_NAME) or each in totals for each in built[name]
        ), name


def test_the_home_office_tables_that_repeat_keys() -> None:
    assert REPEATING == [
        "home_office.asylum_claims",
        "home_office.citizenship_applications",
    ]


@pytest.mark.parametrize("asset", REPEATING)
def test_each_fixture_that_repeats_keys_shows_a_key_given_again_and_a_copy(
    asset: str,
) -> None:
    # A key's later row that differs and a whole copy of its first are each
    # kept and numbered, so the build is seen doing both
    built = every_key(asset=asset)
    again = built.filter(pl.col(REPEAT) > 1).drop(REPEAT)
    first = built.filter(pl.col(REPEAT) == 1).drop(REPEAT)

    copies = again.join(first, on=again.columns, how="semi", nulls_equal=True)

    assert 0 < copies.height < again.height


@dataclass(frozen=True, kw_only=True)
class Written:
    # Where a number's value is written in a fixture's part, and whether as
    # text, as a sheet of figures written as text, as 5,566, writes it
    part: Path
    start: int
    end: int
    text: bool


def _rows_written(*, text: str, at: int) -> int:
    # The rows an ODS row element at this index stands for
    tag = text[at : text.index(">", at)]
    if ODS_REPEATED not in tag:
        return 1
    return int(tag.partition(ODS_REPEATED)[2].partition('"')[0])


def _rows_read_elsewhere_first(*, raw: Path, asset: str, into: Path) -> int:
    # How many of the sheet's rows come before the first the table reads,
    # each read by another declaration, as the passes per hundred's sheet
    # gives the counts of passes first
    source = declared_source(asset=asset)
    elsewhere = rows_elsewhere_of(source=source)
    if elsewhere is None:
        return 0
    header = declared_table(asset=asset).source_names()[elsewhere.column]
    read = read_sheets(path=served(raw=raw, into=into), source=source).collect()
    return next(
        at for at, label in enumerate(read[header]) if label not in elsewhere.labels
    )


def _first_sheet(*, asset: str) -> str:
    # The sheet the table is on, or the first of those it is read across,
    # whose first rows are the first the table reads
    return layouts_of(source=declared_source(asset=asset))[0].sheet


def _ods_row(*, text: str, sheet: str, row: int) -> int:
    # Where the element of the sheet's row of this number starts. An ODS file
    # numbers no row, so they are counted from the sheet's start, a row written
    # once for several blank ones, as SC_01's, as each of them
    at = text.index(f'table:name="{sheet}"')
    counted = 0
    while counted < row:
        at = text.index("<table:table-row", at + 1)
        counted += _rows_written(text=text, at=at)
    return at


def _ods_cell(*, text: str, row: int, column: int) -> int:
    # Where the element of the row's cell in this column starts, the first
    # column being 1, a cell written once for several, as a row's blank end
    # is, as each of them
    at = row
    counted = 0
    while counted < column:
        at = text.index("<table:table-cell", at + 1)
        tag = text[at : text.index(">", at)]
        counted += (
            int(tag.partition(ODS_COLUMNS)[2].partition('"')[0])
            if ODS_COLUMNS in tag
            else 1
        )
    return at


def _number_of_first_row(
    *, raw: Path, asset: str, form: WorkbookFormat, last: bool, skipped: int
) -> Written:
    # Its last number, or its first, a period's in a table whose last period
    # is followed by columns that are no period, of the first row the table
    # reads, past those skipped
    params = declared_source(asset=asset).params
    header = cell_at(reference=str(params[HEADER]))
    if form == WorkbookFormat.XLSX:
        part = raw / TABLE_SHEET
        text = part.read_text(encoding="utf-8")
        row = text.index(f'<row r="{header.row + 1 + skipped}">')
        opening, closing, row_end = "<v>", "</v>", "</row>"
        written = False
    else:
        part = raw / ODS_CONTENT
        text = part.read_text(encoding="utf-8")
        row = _ods_row(
            text=text, sheet=_first_sheet(asset=asset), row=header.row + 1 + skipped
        )
        opening, closing, row_end = ODS_VALUE, '"', "</table:table-row>"
        # A row of no number, its figures written as text, gives its last as
        # its last cell's text
        written = opening not in text[row : text.index(row_end, row)]
        if written:
            opening, closing = "<text:p>", "</text:p>"
    # One row to a line
    end = text.index(row_end, row)
    found = text.rindex(opening, row, end) if last else text.index(opening, row, end)
    start = found + len(opening)
    return Written(part=part, start=start, end=text.index(closing, start), text=written)


def _changed(*, asset: str, into: Path, last: bool) -> Path:
    # A copy of the fixture with one number of the first row it reads one more
    raw = fixtures(asset=asset)["all"]
    changed = into / raw.name
    shutil.copytree(raw, changed)
    number = _number_of_first_row(
        raw=changed,
        asset=asset,
        form=_format_of(raw=raw, into=into),
        last=last,
        skipped=_rows_read_elsewhere_first(raw=raw, asset=asset, into=into),
    )
    text = number.part.read_text(encoding="utf-8")
    old = text[number.start : number.end]
    # A figure written as text changed in its last digit, so it reads as written
    value = (
        old[:-1] + str((int(old[-1]) + 1) % 10) if number.text else str(float(old) + 1)
    )
    number.part.write_text(
        text[: number.start] + value + text[number.end :], encoding="utf-8"
    )
    return changed


def _changed_with_its_copy(*, asset: str, into: Path) -> Path:
    # A copy of the fixture with its first row's latest year one more, and
    # that year's figure again before the years with it, as a release that
    # revises the year gives both
    changed = _changed(asset=asset, into=into, last=True)
    found = {
        last: _number_of_first_row(
            raw=changed,
            asset=asset,
            form=_format_of(raw=fixtures(asset=asset)[KEY], into=into),
            last=last,
            skipped=_rows_read_elsewhere_first(
                raw=fixtures(asset=asset)[KEY], asset=asset, into=into
            ),
        )
        for last in (False, True)
    }
    first, latest = found[False], found[True]
    text = first.part.read_text(encoding="utf-8")
    first.part.write_text(
        text[: first.start] + text[latest.start : latest.end] + text[first.end :],
        encoding="utf-8",
    )
    return changed


@pytest.mark.parametrize("asset", WORKBOOKS)
def test_a_change_to_one_value_of_a_workbook_changes_the_hash(
    tmp_path: Path, asset: str
) -> None:
    # A table whose latest year is given again before its years has both
    # changed, as each release gives them alike
    changed = (
        _changed_with_its_copy(asset=asset, into=tmp_path)
        if asset in BEGUN
        else _changed(asset=asset, into=tmp_path, last=asset not in ENDED)
    )

    content = build(asset=asset, key=KEY, raw=changed, location=tmp_path / "store")

    assert content != read_golden(asset=asset).content[KEY]


# The wide tables whose first row read gives a number after its periods: all
# of those followed by others but the asylum rates split from their counts
# and the unaccompanied children's share, whose rows give z there, as the
# real sheets do, as a test holds
NOTHING_AFTER = [
    "home_office.asylum_appeal_success_rate",
    "home_office.asylum_summary_rates",
    "home_office.unaccompanied_children_asylum_grant_rate",
    UNACCOMPANIED_SHARE,
]
# Defra's family food tables, each found as the newest edition of its workbook
# by the day in its name, whose years are followed by their percentage
# changes, left out, among columns read as each food code's own, the last of
# them the relative standard error of its latest three years
FAMILY_FOOD = [
    asset for asset in WORKBOOKS if FILENAME_DATE in declared_source(asset=asset).params
]
FIGURED_AFTER = [
    asset for asset in ENDED if asset not in NOTHING_AFTER and asset not in FAMILY_FOOD
]


@pytest.mark.parametrize("asset", NOTHING_AFTER)
def test_each_rate_gives_no_number_after_its_periods(
    tmp_path: Path, asset: str
) -> None:
    # Its change over the latest year and that change's percentage, so none
    # is there to change
    source = declared_source(asset=asset)
    starts = after_periods_of(source=source)
    assert starts is not None
    read = read_sheet_table(
        path=served(raw=fixtures(asset=asset)[KEY], into=tmp_path),
        layout=layout_of(source=source),
    ).collect()
    table = declared_table(asset=asset)
    label = table.source_names()["measure"]
    codes = table.columns["measure"].map
    assert codes is not None
    after = [name for name in read.columns if name.startswith(tuple(starts))]
    rows = read.filter(pl.col(label).is_in(list(codes))).select(after).rows()

    # One row a rate, as its labels' map names them
    assert rows == [("z", "z")] * len(codes)


@pytest.mark.parametrize("asset", FIGURED_AFTER)
def test_a_change_to_a_column_after_the_periods_leaves_the_hash_as_it_is(
    tmp_path: Path, asset: str
) -> None:
    # The first row's last number, in the last column after its periods,
    # which is left out
    changed = _changed(asset=asset, into=tmp_path, last=True)

    content = build(asset=asset, key=KEY, raw=changed, location=tmp_path / "store")

    assert content == read_golden(asset=asset).content[KEY]


# How many months before the clock's the newest family food edition may be
FAMILY_FOOD_MONTHS_BACK = 15


def test_the_twelve_family_food_tables_are_each_read_from_the_newest_edition() -> None:
    # By the day its name gives, as Defra attaches each edition beside those
    # before it, the newest no more than 15 months before the clock's, as
    # Defra publishes a year's edition in September, or before in October or
    # November
    assert FAMILY_FOOD == [
        "defra.eating_out_purchases_by_volume",
        "defra.eating_out_purchases_by_volume_and_region",
        "defra.eating_out_purchases_by_weight",
        "defra.eating_out_purchases_by_weight_and_region",
        "defra.food_and_drink_expenditure",
        "defra.food_and_drink_expenditure_by_region",
        "defra.household_egg_purchases",
        "defra.household_egg_purchases_by_region",
        "defra.household_purchases_by_volume",
        "defra.household_purchases_by_volume_and_region",
        "defra.household_purchases_by_weight",
        "defra.household_purchases_by_weight_and_region",
    ]
    for asset in FAMILY_FOOD:
        params = declared_source(asset=asset).params
        assert params[FILENAME_DATE] == "%d%b%y", asset
        assert params[MONTHS_BACK] == FAMILY_FOOD_MONTHS_BACK, asset


# How long a calendar year is written, as 2015, and a financial year written
# with no hyphen, as 201516
YEAR = len("2015")
UNHYPHENED = len("201516")
# The columns each family food table reads alike: the food code and its
# level, the columns after the years read as the code's own, and the year
FOOD_CODE = (
    "code",
    "code_level",
    "rse_indicator",
    "significant_change",
    "trend",
    "three_year_relative_standard_error",
    PERIOD,
)


def _food_key(*, asset: str) -> list[str]:
    # A family food table's key, but for the column of the sheet each row is
    # on, where the table is read across sheets
    sheets = sheet_set_of(source=declared_source(asset=asset))
    return [
        name
        for name in declared_table(asset=asset).primary_key
        if sheets is None or name != sheets.keyed_by
    ]


def test_each_family_food_table_reads_a_code_and_its_years_alike() -> None:
    # A copy in each declaration, as a declaration cannot leave its columns to
    # another; so a change to one is made to the others
    first, *rest = FAMILY_FOOD
    tables = {asset: declared_table(asset=asset) for asset in FAMILY_FOOD}
    sources = {asset: declared_source(asset=asset) for asset in FAMILY_FOOD}

    for asset in rest:
        assert _food_key(asset=asset) == _food_key(asset=first), asset
        assert sources[asset].url == sources[first].url, asset
        assert after_periods_of(source=sources[asset]) == after_periods_of(
            source=sources[first]
        ), asset
        for name in FOOD_CODE:
            assert tables[asset].columns[name] == tables[first].columns[name], name


# The family food tables read across a sheet a region or country, which 16.2x
# takes up, each keyed first by its sheet's name; the UK's table each is
# declared as, of the sheet the UK's workbook gives; and the params in which
# the two differ, but for the file's name: the sheets each is read from
FAMILY_FOOD_BY_REGION = [
    asset
    for asset in FAMILY_FOOD
    if sheet_set_of(source=declared_source(asset=asset)) is not None
]
UK_TABLES = {
    asset: asset.removesuffix("_and_region").removesuffix("_by_region")
    for asset in FAMILY_FOOD_BY_REGION
}
SHEETS_PARAMS = (SHEETS, SHEETS_KEYED_BY, SHEETS_PASSED_OVER)
REGION = "region"
# Each sheet of a region or country, as the workbooks name them
REGION_SHEETS = frozenset(
    {
        "North_East",
        "North_West",
        "Yorks_&_Humber",
        "East_Midlands",
        "West_Midlands",
        "East",
        "London",
        "South_East",
        "South_West",
        "England",
        "Wales",
        "Scotland",
        "Northern_Ireland",
    }
)


def test_the_six_regional_family_food_tables_read_the_regions_alike() -> None:
    # England's nine regions, England, Wales, Scotland and Northern Ireland, a
    # sheet each, in the order each workbook gives them, beside a cover and
    # notes, each row keyed first by its sheet's name
    first = FAMILY_FOOD_BY_REGION[0]

    assert FAMILY_FOOD_BY_REGION == [
        "defra.eating_out_purchases_by_volume_and_region",
        "defra.eating_out_purchases_by_weight_and_region",
        "defra.food_and_drink_expenditure_by_region",
        "defra.household_egg_purchases_by_region",
        "defra.household_purchases_by_volume_and_region",
        "defra.household_purchases_by_weight_and_region",
    ]
    # Each of a UK table of its own
    assert sorted(UK_TABLES.values()) == [
        asset for asset in FAMILY_FOOD if asset not in FAMILY_FOOD_BY_REGION
    ]
    for asset in FAMILY_FOOD_BY_REGION:
        sheets = sheet_set_of(source=declared_source(asset=asset))
        assert sheets is not None
        assert len(sheets.read) == len(REGION_SHEETS), asset
        assert set(sheets.read) == REGION_SHEETS, asset
        assert sheets.keyed_by == REGION, asset
        assert sheets.passed_over == ("Cover_Sheet", "Notes"), asset
        table = declared_table(asset=asset)
        assert table.primary_key[0] == REGION, asset
        assert table.columns[REGION] == declared_table(asset=first).columns[REGION]


@pytest.mark.parametrize("asset", FAMILY_FOOD_BY_REGION)
def test_each_regional_family_food_table_is_declared_as_the_uks_of_its_sheet(
    asset: str,
) -> None:
    # A copy of the UK's, as a declaration cannot leave its columns to
    # another, so a change to one is made to the other: alike but for the
    # file's name, the sheets it is read across and the region each row is of
    uk = UK_TABLES[asset]
    regional, national = declared_table(asset=asset), declared_table(asset=uk)
    params = _params_but(asset=asset, param=FILENAME_PREFIX)
    uk_params = _params_but(asset=uk, param=FILENAME_PREFIX)

    assert list(regional.primary_key) == [REGION, *national.primary_key]
    assert {
        name: column for name, column in regional.columns.items() if name != REGION
    } == dict(national.columns)
    assert {
        name: value for name, value in params.items() if name not in SHEETS_PARAMS
    } == {name: value for name, value in uk_params.items() if name != SHEET}
    assert declared_source(asset=asset).url == declared_source(asset=uk).url


@pytest.mark.parametrize("asset", FAMILY_FOOD)
def test_each_family_food_fixture_keeps_its_years_as_each_is_headed(
    asset: str,
) -> None:
    # A calendar year, as 2015, a financial year, as 2001-02, and one written
    # with no hyphen, as 201516, a year of its own beside 2015, each as its
    # column is headed
    periods = set(every_key(asset=asset)[PERIOD])
    calendar = [each for each in periods if len(each) == YEAR and each.isdigit()]
    hyphened = [each for each in periods if each.partition("-")[2].isdigit()]
    unhyphened = [
        each for each in periods if len(each) == UNHYPHENED and each.isdigit()
    ]

    assert calendar
    assert hyphened
    assert unhyphened
    assert {"2015", "201516"} <= periods
    assert len(calendar) + len(hyphened) + len(unhyphened) == len(periods)


# Each column after a family food table's years, and whether a change to its
# figure changes what the table builds: the percentage changes are worked out
# again from the years, so left out; the relative standard error of the latest
# three years is read
AFTER_THE_YEARS = [
    ("Percentage change since 202324", False),
    ("Percentage change since 202122", False),
    ("Reliability of 3 year percent relative SE", True),
]


def _changed_under(*, asset: str, into: Path, header: str) -> Path:
    # A copy of an ODS fixture with the number under this header cell, in the
    # first row the table reads, one more
    raw = fixtures(asset=asset)[KEY]
    changed = into / raw.name
    shutil.copytree(raw, changed)
    source = declared_source(asset=asset)
    start = cell_at(reference=str(source.params[HEADER]))
    names = read_sheets(path=served(raw=raw, into=into), source=source)
    skipped = _rows_read_elsewhere_first(raw=raw, asset=asset, into=into)
    part = changed / ODS_CONTENT
    text = part.read_text(encoding="utf-8")
    row = _ods_row(
        text=text, sheet=_first_sheet(asset=asset), row=start.row + 1 + skipped
    )
    cell = _ods_cell(
        text=text,
        row=row,
        column=start.column + names.collect_schema().names().index(header),
    )
    begins = text.index(ODS_VALUE, cell, text.index(">", cell)) + len(ODS_VALUE)
    ends = text.index('"', begins)
    value = str(float(text[begins:ends]) + 1)
    part.write_text(text[:begins] + value + text[ends:], encoding="utf-8")
    return changed


@pytest.mark.parametrize(("header", "moves"), AFTER_THE_YEARS)
@pytest.mark.parametrize("asset", FAMILY_FOOD)
def test_a_change_after_the_years_moves_the_hash_where_it_is_read(
    tmp_path: Path, asset: str, header: str, *, moves: bool
) -> None:
    changed = _changed_under(asset=asset, into=tmp_path, header=header)

    content = build(asset=asset, key=KEY, raw=changed, location=tmp_path / "store")

    assert (content != read_golden(asset=asset).content[KEY]) == moves


# MHCLG's tables of an authority, each naming it and giving its code
BY_AUTHORITY = [
    asset
    for asset in WORKBOOKS
    if asset.startswith("mhclg.")
    and "authority_code" in declared_table(asset=asset).columns
]
FIRE_INCIDENTS = "mhclg.fire_incidents_by_authority"
RESPONSE_TIMES = "mhclg.fire_response_times"
ENGLAND = "England"
# The planning quality tables, each of a kind of decision, which each count's
# header names
COUNTY = "mhclg.planning_quality_county_decisions"
PLANNING = {
    "mhclg.planning_quality_major_decisions": "major",
    COUNTY: "county",
    "mhclg.planning_quality_non_major_decisions": "non-major",
}
KIND = "<kind>"


@pytest.mark.parametrize("asset", BY_AUTHORITY)
def test_no_authority_of_an_mhclg_fixture_is_real(asset: str) -> None:
    built = every_key(asset=asset)

    assert all(each.startswith(FAKE_NAME) for each in built["authority"])


def test_the_response_times_group_authorities_as_the_incidents_class_them() -> None:
    # An area is England, an authority, or a class of authorities, written as
    # the incidents' table writes each class before keeping it in lower case
    columns = declared_table(asset=FIRE_INCIDENTS).columns
    classes = {ENGLAND}
    for name in ("metropolitan", "urban_rural"):
        codes = columns[name].map
        assert codes is not None
        classes |= set(codes)
    areas = set(every_key(asset=RESPONSE_TIMES)["area"])

    assert classes <= areas
    assert all(each in classes or each.startswith(FAKE_NAME) for each in areas)


def _planning_columns(*, asset: str) -> dict[str, tuple[dict[str, object], str]]:
    # Each column as declared, beside its header with the kind of decision it
    # names put aside; but for what it reads as none, which only the county
    # table holds back
    kind = PLANNING[asset]
    return {
        name: (
            column.model_dump(exclude={"source_name", "nulls"}),
            (column.source_name or name).lower().replace(kind, KIND),
        )
        for name, column in declared_table(asset=asset).columns.items()
    }


def test_each_planning_quality_table_declares_its_columns_alike() -> None:
    # A copy in each declaration, as a declaration cannot leave its columns to
    # another; so a change to one is made to the others
    first, *rest = (_planning_columns(asset=asset) for asset in PLANNING)

    for columns in rest:
        assert columns == first


def test_only_the_county_planning_table_keys_an_authority_by_its_name_too() -> None:
    # As it lists an authority twice in a quarter, under two spellings of its
    # name, each with figures of its own, which its fixture does too
    pairs = every_key(asset=COUNTY).select("authority_code", "quarter")

    assert pairs.is_duplicated().any()
    for asset in PLANNING:
        key = declared_table(asset=asset).primary_key
        assert ("authority" in key) == (asset == COUNTY), asset


# The wide tables that two sheets of one workbook give alike, but for their
# figures
WIDE_PAIRS = [
    (
        "dft.bus_journeys_by_local_authority",
        "dft.concessionary_bus_journeys_by_local_authority",
    ),
    (
        "mhclg.vacant_dwellings_by_local_authority",
        "mhclg.long_term_vacant_dwellings_by_local_authority",
    ),
    # AVI0102's traffic by service, by airport and at summary reporting
    # airports, each of movements, passengers and freight
    ("dft.air_transport_movements_by_service", "dft.terminal_passengers_by_service"),
    ("dft.air_transport_movements_by_service", "dft.air_freight_by_service"),
    ("dft.terminal_passengers_by_airport", "dft.air_transport_movements_by_airport"),
    ("dft.terminal_passengers_by_airport", "dft.air_freight_by_airport"),
    (
        "dft.air_transport_movements_at_summary_airports",
        "dft.terminal_passengers_at_summary_airports",
    ),
    (
        "dft.air_transport_movements_at_summary_airports",
        "dft.air_freight_at_summary_airports",
    ),
    ("dft.major_port_tonnage_by_quarter", "dft.major_port_units_by_quarter"),
    # PORT0502's sheets by direction, each declared as both directions' sheet
    # of its measure
    ("dft.major_port_tonnage_by_quarter", "dft.major_port_tonnage_inwards_by_quarter"),
    (
        "dft.major_port_tonnage_by_quarter",
        "dft.major_port_tonnage_outwards_by_quarter",
    ),
    ("dft.major_port_units_by_quarter", "dft.major_port_units_inwards_by_quarter"),
    ("dft.major_port_units_by_quarter", "dft.major_port_units_outwards_by_quarter"),
    # The council tax support claimants, all of them and those of working age
    (
        "mhclg.council_tax_support_claimants_by_local_authority",
        "mhclg.council_tax_support_working_age_claimants_by_local_authority",
    ),
]


def test_the_one_hundred_and_nine_wide_tables_a_govuk_page_attaches() -> None:
    assert WIDE == [
        "dcms.museum_and_gallery_visits_monthly",
        "dcms.museum_and_gallery_visits_quarterly",
        "defra.agri_environment_area_by_action",
        "defra.eating_out_purchases_by_volume",
        "defra.eating_out_purchases_by_volume_and_region",
        "defra.eating_out_purchases_by_weight",
        "defra.eating_out_purchases_by_weight_and_region",
        "defra.farm_holdings_by_region",
        "defra.farmed_area_by_region",
        "defra.food_and_drink_expenditure",
        "defra.food_and_drink_expenditure_by_region",
        "defra.household_egg_purchases",
        "defra.household_egg_purchases_by_region",
        "defra.household_purchases_by_volume",
        "defra.household_purchases_by_volume_and_region",
        "defra.household_purchases_by_weight",
        "defra.household_purchases_by_weight_and_region",
        "dft.air_freight_at_summary_airports",
        "dft.air_freight_by_airport",
        "dft.air_freight_by_service",
        "dft.air_transport_movements_at_summary_airports",
        "dft.air_transport_movements_by_airport",
        "dft.air_transport_movements_by_service",
        "dft.bus_journeys_by_local_authority",
        "dft.concessionary_bus_journeys_by_local_authority",
        "dft.concessionary_travel_passes_by_authority",
        "dft.local_a_road_speeds_by_combined_authority",
        "dft.local_a_road_speeds_by_local_authority",
        "dft.local_a_road_speeds_by_transport_body",
        "dft.major_port_tonnage_by_quarter",
        "dft.major_port_tonnage_inwards_by_quarter",
        "dft.major_port_tonnage_outwards_by_quarter",
        "dft.major_port_units_by_quarter",
        "dft.major_port_units_inwards_by_quarter",
        "dft.major_port_units_outwards_by_quarter",
        "dft.older_concessionary_passes_per_hundred_eligible_people_by_authority",
        "dft.public_ev_charging_devices_by_local_authority",
        "dft.public_ev_charging_devices_per_100000_people_by_local_authority",
        "dft.road_goods_lifted_by_commodity",
        "dft.road_goods_moved_by_commodity",
        "dft.road_transport_petroleum_consumption",
        "dft.strategic_road_speeds_by_road",
        "dft.strategic_road_speeds_by_transport_body",
        "dft.terminal_passengers_at_summary_airports",
        "dft.terminal_passengers_by_airport",
        "dft.terminal_passengers_by_service",
        "dft.transport_greenhouse_gas_emissions_by_end_user",
        "dft.transport_greenhouse_gas_emissions_by_industry",
        "dft.transport_greenhouse_gas_emissions_by_source",
        "dft.transport_share_of_domestic_greenhouse_gas_emissions",
        "home_office.asylum_age_assessments",
        "home_office.asylum_appeal_success_rate",
        "home_office.asylum_appeals",
        "home_office.asylum_claimants_by_age",
        "home_office.asylum_claimants_by_nationality",
        "home_office.asylum_claimants_by_prior_route_by_year",
        "home_office.asylum_claims_awaiting_decision",
        "home_office.asylum_grants_by_type",
        "home_office.asylum_initial_decisions_on_children",
        "home_office.asylum_section_4_support_grants",
        "home_office.asylum_summary",
        "home_office.asylum_summary_rates",
        "home_office.asylum_support_by_accommodation",
        "home_office.asylum_support_by_group_type",
        "home_office.british_citizenship_by_route",
        "home_office.british_citizenship_by_year",
        "home_office.british_citizenship_refusals_by_reason",
        "home_office.british_national_overseas_route_by_year",
        "home_office.detention_entries_by_place",
        "home_office.detention_leavers_by_length",
        "home_office.detention_leavers_by_place",
        "home_office.entry_clearance_visas_by_type",
        "home_office.extension_grant_rates_by_category",
        "home_office.extension_grants_by_category",
        "home_office.extension_grants_by_previous_category",
        "home_office.foreign_national_offender_returns_by_nationality",
        "home_office.illegal_entry_arrivals_by_method",
        "home_office.other_british_nationality_grants_by_year",
        "home_office.people_in_detention_by_place",
        "home_office.people_offered_safe_and_legal_routes_by_route",
        "home_office.people_resettled_by_scheme_and_age",
        "home_office.refugee_family_reunion_visas_by_age",
        "home_office.refugee_family_reunion_visas_by_nationality",
        "home_office.same_category_extension_grants",
        "home_office.same_category_share_of_extension_grants",
        "home_office.settlement_grants_by_category",
        "home_office.settlement_grants_by_nationality",
        "home_office.settlement_grants_to_partners",
        "home_office.small_boat_arrivals_by_age_and_sex",
        "home_office.small_boat_arrivals_by_nationality",
        "home_office.ukraine_visa_schemes_by_quarter",
        "home_office.ukraine_visa_schemes_by_year",
        "home_office.unaccompanied_children_asylum_grant_rate",
        "home_office.unaccompanied_children_share_of_asylum_claimants",
        "mhclg.affordable_homes_by_tenure",
        "mhclg.affordable_homes_by_tenure_and_funding_stream",
        "mhclg.council_dwelling_stock_by_local_authority",
        "mhclg.council_tax_support_claimants_by_local_authority",
        "mhclg.council_tax_support_pensioner_claimants_by_local_authority",
        "mhclg.council_tax_support_working_age_claimants_by_local_authority",
        "mhclg.dwelling_stock_by_local_authority",
        "mhclg.households_on_housing_registers_by_local_authority",
        "mhclg.households_on_housing_registers_by_region",
        "mhclg.long_term_vacant_dwellings_by_local_authority",
        "mhclg.net_additional_dwellings_by_combined_authority",
        "mhclg.net_additional_dwellings_by_local_authority",
        "mhclg.net_housing_supply_by_component",
        "mhclg.people_sleeping_rough_by_local_authority",
        "mhclg.vacant_dwellings_by_local_authority",
    ]


def test_the_sixty_three_wide_tables_whose_periods_are_followed_by_others() -> None:
    assert ENDED == [
        "defra.eating_out_purchases_by_volume",
        "defra.eating_out_purchases_by_volume_and_region",
        "defra.eating_out_purchases_by_weight",
        "defra.eating_out_purchases_by_weight_and_region",
        "defra.food_and_drink_expenditure",
        "defra.food_and_drink_expenditure_by_region",
        "defra.household_egg_purchases",
        "defra.household_egg_purchases_by_region",
        "defra.household_purchases_by_volume",
        "defra.household_purchases_by_volume_and_region",
        "defra.household_purchases_by_weight",
        "defra.household_purchases_by_weight_and_region",
        "dft.major_port_tonnage_by_quarter",
        "dft.major_port_tonnage_inwards_by_quarter",
        "dft.major_port_tonnage_outwards_by_quarter",
        "dft.major_port_units_by_quarter",
        "dft.major_port_units_inwards_by_quarter",
        "dft.major_port_units_outwards_by_quarter",
        "home_office.asylum_age_assessments",
        "home_office.asylum_appeal_success_rate",
        "home_office.asylum_appeals",
        "home_office.asylum_claimants_by_age",
        "home_office.asylum_claimants_by_nationality",
        "home_office.asylum_claimants_by_prior_route_by_year",
        "home_office.asylum_claims_awaiting_decision",
        "home_office.asylum_grants_by_type",
        "home_office.asylum_initial_decisions_on_children",
        "home_office.asylum_section_4_support_grants",
        "home_office.asylum_summary",
        "home_office.asylum_summary_rates",
        "home_office.asylum_support_by_accommodation",
        "home_office.asylum_support_by_group_type",
        "home_office.british_citizenship_by_route",
        "home_office.british_citizenship_refusals_by_reason",
        "home_office.british_national_overseas_route_by_year",
        "home_office.detention_entries_by_place",
        "home_office.detention_leavers_by_length",
        "home_office.detention_leavers_by_place",
        "home_office.entry_clearance_visas_by_type",
        "home_office.extension_grant_rates_by_category",
        "home_office.extension_grants_by_category",
        "home_office.extension_grants_by_previous_category",
        "home_office.foreign_national_offender_returns_by_nationality",
        "home_office.illegal_entry_arrivals_by_method",
        "home_office.people_in_detention_by_place",
        "home_office.people_offered_safe_and_legal_routes_by_route",
        "home_office.people_resettled_by_scheme_and_age",
        "home_office.refugee_family_reunion_visas_by_age",
        "home_office.refugee_family_reunion_visas_by_nationality",
        "home_office.same_category_extension_grants",
        "home_office.same_category_share_of_extension_grants",
        "home_office.settlement_grants_by_category",
        "home_office.settlement_grants_by_nationality",
        "home_office.settlement_grants_to_partners",
        "home_office.small_boat_arrivals_by_nationality",
        "home_office.ukraine_visa_schemes_by_quarter",
        "home_office.ukraine_visa_schemes_by_year",
        "home_office.unaccompanied_children_asylum_grant_rate",
        "home_office.unaccompanied_children_share_of_asylum_claimants",
        "mhclg.council_tax_support_claimants_by_local_authority",
        "mhclg.council_tax_support_pensioner_claimants_by_local_authority",
        "mhclg.council_tax_support_working_age_claimants_by_local_authority",
        "mhclg.net_housing_supply_by_component",
    ]


@pytest.mark.parametrize("asset", ENDED)
def test_each_fixture_gives_the_columns_after_its_periods_its_source_declares(
    tmp_path: Path, asset: str
) -> None:
    # Each start a header cell's, so the example reads each column it leaves
    # out, as the real sheet gives it
    source = declared_source(asset=asset)
    starts = after_periods_of(source=source)
    assert starts is not None
    header = read_sheets(
        path=served(raw=fixtures(asset=asset)[KEY], into=tmp_path), source=source
    ).collect_schema()

    for start in starts:
        assert any(name.startswith(start) for name in header), start


def test_the_five_wide_tables_whose_periods_are_preceded_by_others() -> None:
    assert BEGUN == [
        "dft.road_transport_petroleum_consumption",
        "dft.transport_greenhouse_gas_emissions_by_end_user",
        "dft.transport_greenhouse_gas_emissions_by_industry",
        "dft.transport_greenhouse_gas_emissions_by_source",
        "dft.transport_share_of_domestic_greenhouse_gas_emissions",
    ]


@pytest.mark.parametrize("asset", BEGUN)
def test_each_fixture_gives_the_columns_before_its_periods_its_source_declares(
    tmp_path: Path, asset: str
) -> None:
    # Each part a header cell's, so the example reads each column it leaves
    # out, as the real sheet gives it, the latest year's figure again by its
    # gap, headed by the fixture's latest year
    source = declared_source(asset=asset)
    parts = before_periods_of(source=source)
    assert parts is not None
    header = read_sheet_table(
        path=served(raw=fixtures(asset=asset)[KEY], into=tmp_path),
        layout=layout_of(source=source),
    ).collect_schema()

    for part in parts:
        assert any(reads_as(text=name, pattern=part) for name in header), part


# The tables whose rows read give numbers in the columns before their periods
# but the latest year's copy: all but the share, whose one row gives [z]
# there, as the real sheet does
SHARE_OF_EMISSIONS = "dft.transport_share_of_domestic_greenhouse_gas_emissions"
FIGURED_BEFORE = [asset for asset in BEGUN if asset != SHARE_OF_EMISSIONS]
ODS_CELL = "<table:table-cell"
ODS_VALUE = 'office:value="'


def _changed_but_the_copy(*, asset: str, into: Path) -> Path:
    # A copy of the fixture with every number of the columns before its
    # periods but the latest year's copy one more, in every row below its
    # header, as a release that works out the share and changes anew gives
    raw = fixtures(asset=asset)[KEY]
    changed = into / raw.name
    shutil.copytree(raw, changed)
    source = declared_source(asset=asset)
    parts = before_periods_of(source=source)
    assert parts is not None
    header = read_sheet_table(
        path=served(raw=raw, into=into), layout=layout_of(source=source)
    ).collect_schema()
    # Each header cell's place in its row, as the table's header starts in
    # column A, and each row is written cell by cell to its last
    places = {
        place
        for place, name in enumerate(header)
        if any(
            reads_as(text=name, pattern=part)
            for part in parts
            if not part.startswith(GAP)
        )
    }
    part = changed / ODS_CONTENT
    before, sheet, after = part.read_text(encoding="utf-8").partition(
        f'table:name="{source.params[SHEET]}"'
    )
    table, end, rest = after.partition("</table:table>")
    lines = table.split("\n")
    rows = [at for at, line in enumerate(lines) if line.startswith("<table:table-row>")]
    below = rows[cell_at(reference=str(source.params[HEADER])).row :]
    for at in below:
        cells = lines[at].split(ODS_CELL)
        for place in places:
            cell = cells[place + 1]
            if ODS_VALUE in cell:
                start = cell.index(ODS_VALUE) + len(ODS_VALUE)
                stop = cell.index('"', start)
                cells[place + 1] = (
                    cell[:start] + str(float(cell[start:stop]) + 1) + cell[stop:]
                )
        lines[at] = ODS_CELL.join(cells)
    part.write_text(before + sheet + "\n".join(lines) + end + rest, encoding="utf-8")
    return changed


@pytest.mark.parametrize("asset", FIGURED_BEFORE)
def test_a_change_to_the_share_and_changes_before_the_periods_leaves_the_hash(
    tmp_path: Path, asset: str
) -> None:
    # Each worked out again from the years kept, so left out, and the table
    # builds as before, though every one of their numbers changes
    changed = _changed_but_the_copy(asset=asset, into=tmp_path)

    content = build(asset=asset, key=KEY, raw=changed, location=tmp_path / "store")

    assert (changed / ODS_CONTENT).read_text(encoding="utf-8") != (
        fixtures(asset=asset)[KEY] / ODS_CONTENT
    ).read_text(encoding="utf-8")
    assert content == read_golden(asset=asset).content[KEY]


@pytest.mark.parametrize("asset", BEGUN)
def test_a_change_to_the_latest_years_figure_again_fails_the_build(
    tmp_path: Path, asset: str
) -> None:
    # The first row's first number, the latest year's figure again, which is
    # left out only as a copy of that year's, so one that is not fails
    changed = _changed(asset=asset, into=tmp_path, last=False)

    with pytest.raises(CleanError) as raised:
        build(asset=asset, key=KEY, raw=changed, location=tmp_path / "store")

    assert "emphasised (" in str(raised.value)
    assert (
        "a period's figures again as params.before_periods reads it, and a figure"
        " of it is"
    ) in str(raised.value)


# The greenhouse gas tables of ENV0201, each of a sheet of its own, by
# source, end user and industry, and the share split from the first
GREENHOUSE_GASES = [
    "dft.transport_greenhouse_gas_emissions_by_source",
    "dft.transport_greenhouse_gas_emissions_by_end_user",
    "dft.transport_greenhouse_gas_emissions_by_industry",
]
# What their params may differ by: the sheet each reads, how its share of the
# total is headed before its years, and the rows another declaration reads
BY_SHEET = frozenset({SHEET, BEFORE_PERIODS, ROWS_ELSEWHERE, ROWS_ELSEWHERE_BY})


@pytest.mark.parametrize("asset", GREENHOUSE_GASES[1:])
def test_each_greenhouse_gas_table_is_declared_as_by_source_but_for_its_sheet(
    asset: str,
) -> None:
    # A copy in each declaration, as a declaration cannot leave its source or
    # columns to another; so a change to one is made to the others: each its
    # own sheet, its rows named by its own column, and its share's heading,
    # but its years, figures and their bounds alike
    first, other = (declaration(asset=each) for each in (GREENHOUSE_GASES[0], asset))
    assert first.source is not None
    assert other.source is not None
    assert first.table is not None
    assert other.table is not None
    params = [
        {name: value for name, value in source.params.items() if name not in BY_SHEET}
        for source in (first.source, other.source)
    ]

    assert params[0] == params[1]
    assert first.source.model_dump(exclude={"params"}) == other.source.model_dump(
        exclude={"params"}
    )
    for name in (PERIOD, VALUE):
        assert first.table.columns[name] == other.table.columns[name], name
    firsts, others = (
        before_periods_of(source=source) for source in (first.source, other.source)
    )
    assert firsts is not None
    assert others is not None
    assert (firsts[0], firsts[-1]) == (others[0], others[-1])


@pytest.mark.parametrize("asset", MONTHS)
def test_each_fixture_gives_periods_of_both_kinds_its_source_declares(
    asset: str,
) -> None:
    # Two of the second kind, a year apart, each with its month, beside the
    # table's own but where the sheet gives none, as the real sheet gives them
    built = every_key(asset=asset)
    named = built.filter(pl.col(MONTH_NAMED)).select(PERIOD, PERIOD_MONTH).unique()
    own = built.filter(~pl.col(MONTH_NAMED))
    years = FROZEN_YEARS.get(asset, LATEST_YEARS)

    assert named[PERIOD].sort().to_list() == years
    assert named[PERIOD_MONTH].null_count() == 0
    assert own[PERIOD_MONTH].null_count() == own.height
    assert (own.height > 0) == (asset != YEARS_ENDING_ALONE)


def test_a_year_ending_in_december_is_kept_beside_the_calendar_year_it_is() -> None:
    # As December's release could give it, of the same figures, each a row of
    # its own, keyed apart by its kind
    built = every_key(asset=DECEMBER_RELEASE)
    key = declared_table(asset=DECEMBER_RELEASE).primary_key
    december = built.filter(pl.col(MONTH_NAMED)).drop(PERIOD_MONTH, MONTH_NAMED)
    calendar = built.filter(~pl.col(MONTH_NAMED)).drop(PERIOD_MONTH, MONTH_NAMED)

    assert set(built.filter(pl.col(MONTH_NAMED))[PERIOD_MONTH]) == {DECEMBER}
    assert december.height > 0
    assert december.join(calendar, on=list(december.columns), how="anti").is_empty()
    assert not built.select(key).is_duplicated().any()


def test_each_home_office_summary_table_ends_its_years_alike() -> None:
    # Each a calendar year, followed by the years ending in the latest
    # quarter, read as periods of a second kind, and the change between them,
    # left out, a copy in each declaration, as a declaration cannot leave its
    # params to another; so a change to one is made to the others, but that
    # the asylum support tables head the percentage otherwise and that the
    # arrivals by age and sex give no change
    sources = {asset: declared_source(asset=asset) for asset in SUMMARIES}
    tables = {asset: declared_table(asset=asset) for asset in SUMMARIES}
    first = SUMMARIES[0]

    assert SUMMARIES == [
        "home_office.asylum_age_assessments",
        "home_office.asylum_appeal_success_rate",
        "home_office.asylum_appeals",
        "home_office.asylum_claimants_by_age",
        "home_office.asylum_claimants_by_nationality",
        "home_office.asylum_claimants_by_prior_route_by_year",
        "home_office.asylum_grants_by_type",
        "home_office.asylum_initial_decisions_on_children",
        "home_office.asylum_section_4_support_grants",
        "home_office.asylum_summary",
        "home_office.asylum_summary_rates",
        "home_office.british_citizenship_by_route",
        "home_office.british_citizenship_refusals_by_reason",
        "home_office.british_national_overseas_route_by_year",
        "home_office.detention_entries_by_place",
        "home_office.detention_leavers_by_length",
        "home_office.detention_leavers_by_place",
        "home_office.entry_clearance_visas_by_type",
        "home_office.extension_grant_rates_by_category",
        "home_office.extension_grants_by_category",
        "home_office.illegal_entry_arrivals_by_method",
        "home_office.people_offered_safe_and_legal_routes_by_route",
        "home_office.people_resettled_by_scheme_and_age",
        "home_office.refugee_family_reunion_visas_by_age",
        "home_office.refugee_family_reunion_visas_by_nationality",
        "home_office.settlement_grants_by_category",
        "home_office.settlement_grants_by_nationality",
        "home_office.small_boat_arrivals_by_age_and_sex",
        "home_office.small_boat_arrivals_by_nationality",
        "home_office.ukraine_visa_schemes_by_year",
        "home_office.unaccompanied_children_asylum_grant_rate",
        "home_office.unaccompanied_children_share_of_asylum_claimants",
    ]
    followed = [asset for asset in SUMMARIES if asset in ENDED]
    assert [asset for asset in SUMMARIES if asset not in followed] == [UNCHANGED]
    for asset in followed:
        headed = next(
            other for other in followed if (other in SUPPORT) == (asset in SUPPORT)
        )
        params = sources[asset].params
        assert params[AFTER_PERIODS] == sources[headed].params[AFTER_PERIODS]
    for asset in SUMMARIES:
        params = sources[asset].params
        assert params[MONTH_PERIODS] == sources[first].params[MONTH_PERIODS]
        for column in (PERIOD, PERIOD_MONTH, MONTH_NAMED):
            assert tables[asset].columns[column] == tables[first].columns[column]
        # A row a label, its one id column, keyed by it, the kind and the year,
        # and by the group each row is read with first, where its rows come in
        # groups, as Asy_01a's age bands do; and whether a year is part of it
        # only, and its last quarter, after the value, where its latest year
        # is headed so
        grouped = (
            (GROUP_NAME,) if group_rows_of(source=sources[asset]) is not None else ()
        )
        parts = PART_YEAR_COLUMNS if keeps_part_years(table=tables[asset]) else ()
        columns = list(tables[asset].columns)
        label = columns[len(grouped)]
        assert columns == [
            *grouped,
            label,
            PERIOD,
            PERIOD_MONTH,
            MONTH_NAMED,
            VALUE,
            *parts,
        ]
        assert tables[asset].primary_key == (*grouped, label, MONTH_NAMED, PERIOD)


def test_the_arrivals_by_age_and_sex_end_their_sheet_with_the_years_ending(
    tmp_path: Path,
) -> None:
    # So no column is left out after them, and one a release adds is read as
    # a year, and fails as one, as a variant shows
    source = declared_source(asset=UNCHANGED)
    header = read_sheet_table(
        path=served(raw=fixtures(asset=UNCHANGED)[KEY], into=tmp_path),
        layout=layout_of(source=source),
    ).collect_schema()

    assert AFTER_PERIODS not in source.params
    assert header.names()[-2:] == [
        "Year ending September 2025",
        "Year ending September 2026",
    ]


def test_the_asylum_support_tables_head_their_percentage_alike() -> None:
    # As % change in the latest year, as no other summary table that gives
    # the change does
    starts = {declared_source(asset=asset).params[AFTER_PERIODS] for asset in SUPPORT}
    others = {
        declared_source(asset=asset).params[AFTER_PERIODS]
        for asset in SUMMARIES
        if asset not in {*SUPPORT, UNCHANGED}
    }

    assert len(starts) == len(others) == 1
    assert starts != others


def test_the_years_ending_alone_are_read_as_the_summary_tables_read_theirs() -> None:
    # Headed year ending September 2026 [p], in lower case, as no other
    # summary table heads them, and followed alike, its mark that each is
    # provisional kept, as its sheet defines it
    source = declared_source(asset=YEARS_ENDING_ALONE)
    table = declared_table(asset=YEARS_ENDING_ALONE)
    summary = declared_source(asset=SUMMARIES[0]).params
    label, *added = table.columns

    assert source.params[MONTH_PERIODS] == "year ending %B %Y"
    assert source.params[AFTER_PERIODS] == summary[AFTER_PERIODS]
    assert added == [PERIOD, PERIOD_MONTH, MONTH_NAMED, VALUE, MARKED_PROVISIONAL]
    assert table.primary_key == (label, MONTH_NAMED, PERIOD)


def test_the_people_on_support_are_declared_alike_but_for_their_rows() -> None:
    # By accommodation and by group type, each column the end of a month,
    # their labels and markers of no figure their own
    first, second = ON_SUPPORT

    _alike_but(first=first, second=second, unlike=BOUNDS_MAP_AND_NULLS)
    _sheets_of_one_workbook(first=first, second=second)


# The summary tables whose every column is the end of a month or a day, each
# December's and then the latest quarter's and the same quarter's a year
# before, so two of a year, and the two of 2025 each fixture gives
DECEMBER_AND_SEPTEMBER = {
    **dict.fromkeys(ON_SUPPORT, frozenset({date(2025, 9, 1), date(2025, 12, 1)})),
    "home_office.people_in_detention_by_place": frozenset(
        {date(2025, 9, 30), date(2025, 12, 31)}
    ),
}


@pytest.mark.parametrize(("asset", "ends"), DECEMBER_AND_SEPTEMBER.items())
def test_each_table_of_ends_is_read_at_each_end_two_of_a_year(
    asset: str, ends: frozenset[date]
) -> None:
    # December's and the latest quarter's, as Dec 2025 and Sep 2025, or 31 Dec
    # 2025 and 30 Sep 2025, each read as the date it is, as
    # params.month_periods could not key them apart
    periods = set(every_key(asset=asset)[PERIOD])

    assert month_periods_of(source=declared_source(asset=asset)) is None
    assert ends <= periods


# The Home Office's summary tables whose rows come in groups, each led by a
# row of its own, and the labels each gives under more than one group, so no
# label alone is a key: none where a table reads one row of its sheet, as a
# share split off its counts
GROUPED = {
    "home_office.asylum_claimants_by_age": {
        "13 and under",
        "14 to 15",
        "16 to 17",
        "18 and over",
    },
    "home_office.detention_entries_by_place": {"Colnbrook", "Yarl's Wood"},
    "home_office.detention_leavers_by_place": {"Colnbrook", "Yarl's Wood"},
    "home_office.extension_grants_by_previous_category": {
        f"Previous category of leave group - {previous}"
        for previous in ("Work", "Study", "Family", "Other", "Unknown")
    },
    "home_office.people_in_detention_by_place": {"Colnbrook", "Yarl's Wood"},
    "home_office.same_category_extension_grants": set(),
    "home_office.same_category_share_of_extension_grants": set(),
    "home_office.settlement_grants_by_category": {"Main applicant", "Dependant"},
    "home_office.settlement_grants_to_partners": {
        (
            "Granted settlement due to domestic violence after leave to remain"
            " granted as a spouse (Other Category of Leave)"
        )
    },
    "home_office.small_boat_arrivals_by_age_and_sex": {"Male", "Female", "Unknown"},
    UNACCOMPANIED_SHARE: set(),
}
# Of those, the tables whose every group row that leads rows of its own is
# their sum, as the real sheets' are, so a reader sums it again from the rows
# built: not Asy_01a's, whose groups count those of no known age too, nor
# Se_04's, whose grants after domestic violence are of another category than
# the total above them
SUMMED = [
    "home_office.detention_entries_by_place",
    "home_office.detention_leavers_by_place",
    "home_office.extension_grants_by_previous_category",
    "home_office.people_in_detention_by_place",
    "home_office.settlement_grants_by_category",
    "home_office.small_boat_arrivals_by_age_and_sex",
]


def test_the_home_office_summary_tables_whose_rows_come_in_groups() -> None:
    assert list(GROUPED) == [
        asset
        for asset in WIDE
        if asset.startswith("home_office.")
        and group_rows_of(source=declared_source(asset=asset)) is not None
    ]


@pytest.mark.parametrize("asset", GROUPED)
def test_each_group_leads_the_rows_its_source_names_and_no_others(asset: str) -> None:
    # As the fixture gives them: each row that leads no group read with one
    # whose source names it among the rows it leads, and each it names given,
    # but the rows another declaration reads, which this one passes over
    groups = group_rows_of(source=declared_source(asset=asset))
    assert groups is not None
    assert groups.members is not None
    label = _label_of(asset=asset)
    codes = _mapped(asset=asset, column=label)
    led = every_key(asset=asset).filter(pl.col(label) != pl.col(GROUP_NAME))
    named = {
        (group, row)
        for group, rows in groups.members.items()
        for row in rows
        if row in codes
    }

    assert set(led.select(GROUP_NAME, label).unique().iter_rows()) == named


def _label_of(*, asset: str) -> str:
    # The column of a grouped summary table's labels, the one after its group
    return list(declared_table(asset=asset).columns)[1]


@pytest.mark.parametrize(("asset", "repeated"), GROUPED.items())
def test_each_label_given_under_more_than_one_group_is_read_with_each(
    asset: str, repeated: set[str]
) -> None:
    # Each a key of its own with its group, as Colnbrook is both a removal
    # centre and a short-term holding facility
    label = _label_of(asset=asset)
    pairs = every_key(asset=asset).select(GROUP_NAME, label).unique()

    assert set(pairs.filter(pl.col(label).is_duplicated())[label]) == repeated


@pytest.mark.parametrize("asset", SUMMED)
def test_each_group_row_is_the_sum_of_the_rows_it_leads(asset: str) -> None:
    built = every_key(asset=asset)
    label = _label_of(asset=asset)
    periods = [name for name in (PERIOD, MONTH_NAMED) if name in built.columns]
    leads = pl.col(label) == pl.col(GROUP_NAME)
    sums = (
        built.filter(~leads)
        .group_by(GROUP_NAME, *periods)
        .agg(pl.col(VALUE).sum().alias("summed"))
    )
    summed = built.filter(leads).join(sums, on=[GROUP_NAME, *periods])

    assert not summed.is_empty()
    assert (summed[VALUE].fill_null(0) == summed["summed"]).all()


# The summary tables by nationality, each naming those of the most in the
# latest year ending, then the rows of the rest its sheet gives
SUMMARY_NATIONALITIES = {
    "home_office.asylum_claimants_by_nationality": {"Other", "Total"},
    "home_office.foreign_national_offender_returns_by_nationality": {
        "Other nationalities",
        "Total",
    },
    "home_office.refugee_family_reunion_visas_by_nationality": {
        "Other",
        "Total grants",
    },
    "home_office.settlement_grants_by_nationality": {"Other", "Total"},
    "home_office.small_boat_arrivals_by_nationality": {
        "All other nationalities",
        "Not currently recorded",
        "Total",
    },
}


def test_the_home_office_summary_tables_by_nationality() -> None:
    assert list(SUMMARY_NATIONALITIES) == [
        asset
        for asset in WIDE
        if asset.startswith("home_office.")
        and "nationality" in declared_table(asset=asset).columns
    ]


@pytest.mark.parametrize(("asset", "rest"), SUMMARY_NATIONALITIES.items())
def test_no_nationality_of_a_home_office_summary_fixture_is_real(
    asset: str, rest: set[str]
) -> None:
    named = set(every_key(asset=asset)["nationality"])

    assert rest <= named
    assert all(each.startswith(FAKE_NAME) for each in named - rest)


# The safe and legal routes summary tables, whose latest calendar year is
# headed as the part of it its figures cover, as their real sheets head it
# until December's release gives it whole, and the year and its last quarter
PART_YEARS = [
    asset for asset in WIDE if keeps_part_years(table=declared_table(asset=asset))
]
PART_HEADER = "<text:p>2026 (Q1 - Q3 only)</text:p>"
PART = 2026
PART_LAST_QUARTER = 3


def test_the_tables_that_keep_a_part_year() -> None:
    assert PART_YEARS == [
        "home_office.british_national_overseas_route_by_year",
        "home_office.people_offered_safe_and_legal_routes_by_route",
        "home_office.people_resettled_by_scheme_and_age",
        "home_office.refugee_family_reunion_visas_by_age",
        "home_office.refugee_family_reunion_visas_by_nationality",
        "home_office.ukraine_visa_schemes_by_year",
    ]
    first = declared_table(asset=PART_YEARS[0]).columns
    for asset in PART_YEARS:
        columns = declared_table(asset=asset).columns
        for column in PART_YEAR_COLUMNS:
            assert columns[column] == first[column], asset


@pytest.mark.parametrize("asset", PART_YEARS)
def test_each_part_year_fixture_flags_its_latest_calendar_year_alone(
    asset: str,
) -> None:
    # Every figure of the year its header says it covers part of, a marker's
    # too, with the last quarter it covers, and no other, a year ending in the
    # latest quarter of the same year among them
    built = every_key(asset=asset)
    part = built.filter(pl.col(PART_YEAR))
    whole = built.filter(~pl.col(PART_YEAR))
    latest = built.filter(~pl.col(MONTH_NAMED) & (pl.col(PERIOD) == PART))

    assert PART_HEADER in _sheet_of(asset=asset)
    assert part.height > 0
    assert part.equals(latest)
    assert set(part[LAST_QUARTER]) == {PART_LAST_QUARTER}
    assert whole[LAST_QUARTER].null_count() == whole.height
    assert PART in whole.filter(pl.col(MONTH_NAMED))[PERIOD].to_list()


# The visas granted, whose sheet writes each figure to 2021 as text, and the
# arrivals by illegal routes, whose sheet heads 2022 with its note in a span
# of its own
VISAS = "home_office.entry_clearance_visas_by_type"
WRITTEN_AS_TEXT = 2021
ARRIVALS = "home_office.illegal_entry_arrivals_by_method"
NOTED_YEAR = 2022
NOTED = '<text:p>2022<text:s/><text:span text:style-name="T1">[Note 8]</text:span>'


def test_the_visas_fixture_writes_its_first_year_as_text_as_its_sheet_does() -> None:
    # With no commas, each read as the number it is
    sheet = _sheet_of(asset=VISAS)
    first = every_key(asset=VISAS).filter(
        ~pl.col(MONTH_NAMED) & (pl.col(PERIOD) == WRITTEN_AS_TEXT)
    )
    written = first[VALUE].drop_nulls().to_list()

    assert written
    for value in written:
        assert f'office:value-type="string"><text:p>{value}</text:p>' in sheet, value


def test_the_arrivals_fixture_heads_a_year_with_its_note_as_its_sheet_does() -> None:
    # 2022 [Note 8], its note left out of the year, as a note in square
    # brackets is
    years = every_key(asset=ARRIVALS).filter(~pl.col(MONTH_NAMED))[PERIOD]

    assert NOTED in _sheet_of(asset=ARRIVALS)
    assert NOTED_YEAR in years.to_list()


@pytest.mark.parametrize("asset", WIDE)
def test_each_wide_table_keys_by_its_period_last_and_declares_its_value_last(
    asset: str,
) -> None:
    # Its id columns, then the period, the month of a period of a second kind
    # and whether it is of that kind where it reads them, and the value the
    # reader adds, and the columns of its periods' marks and of a part year it
    # adds beside the value where the table declares them, so every wide
    # table reads alike
    source = declared_source(asset=asset)
    table = declared_table(asset=asset)
    months = month_periods_of(source=source) is not None
    added = [
        PERIOD,
        *([PERIOD_MONTH, MONTH_NAMED] if months else []),
        VALUE,
        *(mark.column for mark in declared_marks(table=table)),
        *(PART_YEAR_COLUMNS if keeps_part_years(table=table) else ()),
    ]

    assert table.primary_key[-1] == PERIOD
    assert list(table.columns)[-len(added) :] == added


# What two tables' columns may differ by: their bounds, each from its own
# figures, and their markers of no figure, or their labels' map, where a
# test says how
BOUNDS = frozenset({"bounds"})
BOUNDS_AND_NULLS = frozenset({"bounds", "nulls"})
BOUNDS_AND_MAP = frozenset({"bounds", "map"})
BOUNDS_MAP_AND_NULLS = frozenset({"bounds", "map", "nulls"})


def _alike_but(*, first: str, second: str, unlike: frozenset[str]) -> None:
    # A copy in each declaration, as a declaration cannot leave its columns to
    # another; so a change to one is made to the other, but for the fields of
    # each column named
    tables = [declared_table(asset=asset) for asset in (first, second)]

    assert tables[0].model_dump(exclude={"columns"}) == tables[1].model_dump(
        exclude={"columns"}
    )
    _columns_alike_but(
        firsts=tables[0].columns, seconds=tables[1].columns, unlike=unlike
    )


def _columns_alike_but(
    *,
    firsts: Mapping[str, Column],
    seconds: Mapping[str, Column],
    unlike: frozenset[str],
) -> None:
    excluded = set(unlike)

    assert list(firsts) == list(seconds)
    for name, column in firsts.items():
        assert column.model_dump(exclude=excluded) == seconds[name].model_dump(
            exclude=excluded
        ), name


def _one_null_more(*, first: str, second: str, null: str) -> None:
    # The first's values read one marker of no figure more, which its sheet
    # writes and the second's does not
    firsts, seconds = (declared_table(asset=asset).columns for asset in (first, second))

    assert null not in seconds[VALUE].nulls
    assert set(firsts[VALUE].nulls) == {*seconds[VALUE].nulls, null}


def _params_but(*, asset: str, param: str) -> dict[str, str | int | float | bool]:
    params = declared_source(asset=asset).params
    return {name: value for name, value in params.items() if name != param}


def _sheet_of(*, asset: str) -> str:
    # The text of an ODS fixture's content from its table's sheet on
    raw = fixtures(asset=asset)[KEY] / ODS_CONTENT
    return raw.read_text(encoding="utf-8").partition(
        f'table:name="{declared_source(asset=asset).params[SHEET]}"'
    )[2]


def _sheets_of_one_workbook(*, first: str, second: str) -> None:
    # Found alike, each read from a sheet of its own, laid out alike
    sources = [declared_source(asset=asset) for asset in (first, second)]

    assert sources[0].model_dump(exclude={"params"}) == sources[1].model_dump(
        exclude={"params"}
    )
    assert sources[0].params[SHEET] != sources[1].params[SHEET]
    assert _params_but(asset=first, param=SHEET) == _params_but(
        asset=second, param=SHEET
    )


@pytest.mark.parametrize(("first", "second"), WIDE_PAIRS)
def test_two_sheets_of_a_workbook_are_declared_alike_but_for_their_bounds(
    first: str, second: str
) -> None:
    _alike_but(first=first, second=second, unlike=BOUNDS)
    _sheets_of_one_workbook(first=first, second=second)


# The council tax support claimants who are pensioners, the workbook's table
# 2, which alone writes .... where tables 3 and 4 write [z], in two quarters
# after a district was merged, as its fixture does once
PENSIONERS = "mhclg.council_tax_support_pensioner_claimants_by_local_authority"
WORKING_AGE = "mhclg.council_tax_support_working_age_claimants_by_local_authority"
STRAY = "...."


def test_the_pensioners_are_declared_as_those_of_working_age_but_for_a_null() -> None:
    sheet = _sheet_of(asset=PENSIONERS)

    _alike_but(first=PENSIONERS, second=WORKING_AGE, unlike=BOUNDS_AND_NULLS)
    _one_null_more(first=PENSIONERS, second=WORKING_AGE, null=STRAY)
    _sheets_of_one_workbook(first=PENSIONERS, second=WORKING_AGE)
    assert sheet.count(f"<text:p>{STRAY}</text:p>") == 1


# MHCLG's council tax support claimants, whose department's own code of an
# authority puts 99 after its letter, as E9901, where no real one has it, and
# gives England and each region as its Region writes it
COUNCIL_TAX_SUPPORT = [
    asset for asset in WIDE if asset.startswith("mhclg.council_tax_support_")
]
NOT_AN_AUTHORITY = "Eng"


@pytest.mark.parametrize("asset", COUNCIL_TAX_SUPPORT)
def test_no_code_of_a_council_tax_support_fixture_is_real(asset: str) -> None:
    built = every_key(asset=asset)
    authority = pl.col("class") != NOT_AN_AUTHORITY
    authorities = built.filter(authority)
    others = built.filter(~authority)

    assert not authorities.is_empty()
    assert all(each[1:3] == FAKE_CODE for each in authorities["e_code"])
    assert not others.is_empty()
    assert (others["e_code"] == others["region"]).all()


# The tables of two workbooks, each on a page of its own, laid out alike, so
# declared alike but for their figures
WORKBOOK_PAIRS = [
    (
        "mhclg.households_on_housing_registers_by_local_authority",
        "mhclg.council_dwelling_stock_by_local_authority",
    ),
]


@pytest.mark.parametrize(("first", "second"), WORKBOOK_PAIRS)
def test_two_workbooks_laid_out_alike_are_declared_alike_but_for_their_bounds(
    first: str, second: str
) -> None:
    sources = [declared_source(asset=asset) for asset in (first, second)]

    _alike_but(first=first, second=second, unlike=BOUNDS)
    assert sources[0].url != sources[1].url
    assert sources[0].params[FILENAME_PREFIX] != sources[1].params[FILENAME_PREFIX]
    assert _params_but(asset=first, param=FILENAME_PREFIX) == _params_but(
        asset=second, param=FILENAME_PREFIX
    )


# The tables one sheet is split into, each reading its own rows by the label
# a column gives, as BUS08b gives counts of passes and the older people's
# passes per hundred eligible older people in one column of figures, and
# Asy_01a counts of people claiming asylum and the unaccompanied children's
# share of them, so each table's figures are in one unit
SPLIT_SHEETS = [
    (
        "dft.concessionary_travel_passes_by_authority",
        "dft.older_concessionary_passes_per_hundred_eligible_people_by_authority",
    ),
    ("home_office.asylum_claimants_by_age", UNACCOMPANIED_SHARE),
    # The Home Office's summary tables that give rates among their counts,
    # each split as BUS08b is, its counts under its own name
    ("home_office.asylum_summary", "home_office.asylum_summary_rates"),
    (
        "home_office.asylum_initial_decisions_on_children",
        "home_office.unaccompanied_children_asylum_grant_rate",
    ),
    ("home_office.asylum_appeals", "home_office.asylum_appeal_success_rate"),
    (
        "home_office.extension_grants_by_category",
        "home_office.extension_grant_rates_by_category",
    ),
    # Defra's family food purchases, each row giving its unit, the household's
    # by weight, by volume and, for eggs, by number, and the eating out
    # purchases by weight and by volume
    (
        "defra.household_purchases_by_weight",
        "defra.household_purchases_by_volume",
        "defra.household_egg_purchases",
    ),
    ("defra.eating_out_purchases_by_weight", "defra.eating_out_purchases_by_volume"),
    # And each by region, read across a sheet a region or country
    (
        "defra.household_purchases_by_weight_and_region",
        "defra.household_purchases_by_volume_and_region",
        "defra.household_egg_purchases_by_region",
    ),
    (
        "defra.eating_out_purchases_by_weight_and_region",
        "defra.eating_out_purchases_by_volume_and_region",
    ),
    # And Exe_02, whose last two rows, the extensions in the same category as
    # before and their share, are each split off as Asy_01a's share is, each
    # pinned to its group
    (
        "home_office.extension_grants_by_previous_category",
        "home_office.same_category_extension_grants",
        "home_office.same_category_share_of_extension_grants",
    ),
    # And DfT's ENV0201a, whose one row of transport's share of the net
    # domestic emissions is split off from its emissions, though its years are
    # headed in millions of tonnes as theirs are
    (
        "dft.transport_greenhouse_gas_emissions_by_source",
        "dft.transport_share_of_domestic_greenhouse_gas_emissions",
    ),
]


# Every dataset that passes over rows another declaration reads, of any
# pattern, as every dataset has an example
PASSING_OVER = [
    asset
    for asset in ASSETS
    if (source := declaration(asset=asset).source) is not None
    and ROWS_ELSEWHERE in source.params
]


def test_every_table_that_passes_over_rows_is_of_a_split_sheet() -> None:
    # So each is held to the table that reads the rows it passes over, a
    # table added among them too
    assert sorted(asset for split in SPLIT_SHEETS for asset in split) == PASSING_OVER


@pytest.mark.parametrize("split", SPLIT_SHEETS)
def test_each_table_of_a_sheet_passes_over_the_rows_the_others_read(
    split: tuple[str, ...],
) -> None:
    # By the labels the others' maps read, so a label added is read by none,
    # and fails every build, as each variant of a measure added shows
    for passing in split:
        elsewhere = rows_elsewhere_of(source=declared_source(asset=passing))
        assert elsewhere is not None
        read = [
            _mapped(asset=reading, column=elsewhere.column)
            for reading in split
            if reading != passing
        ]
        assert set(elsewhere.labels) == set().union(*read), passing


def _mapped(*, asset: str, column: str) -> set[str]:
    # The labels a table's column reads, as its map gives them
    codes = declared_table(asset=asset).columns[column].map
    assert codes is not None
    return set(codes)


# Each table of a split sheet beside the first, which the others are declared
# as
SPLIT_PAIRS = [(split[0], other) for split in SPLIT_SHEETS for other in split[1:]]


@pytest.mark.parametrize(("first", "second"), SPLIT_PAIRS)
def test_the_tables_of_a_sheet_are_declared_alike_but_for_their_rows(
    first: str, second: str
) -> None:
    # A copy in each declaration, as a declaration cannot leave its columns to
    # another; so a change to one is made to the other: alike but for the
    # rows each passes over, the labels it reads and the groups it reads them
    # in, where its rows come in groups, and its figures
    sources = [declared_source(asset=asset) for asset in (first, second)]
    tables = [declared_table(asset=asset) for asset in (first, second)]
    elsewhere = rows_elsewhere_of(source=sources[0])
    assert elsewhere is not None
    mapped = {elsewhere.column, GROUP_NAME}

    assert sources[0].model_dump(exclude={"params"}) == sources[1].model_dump(
        exclude={"params"}
    )
    assert _params_but(asset=first, param=ROWS_ELSEWHERE) == _params_but(
        asset=second, param=ROWS_ELSEWHERE
    )
    assert tables[0].model_dump(exclude={"columns"}) == tables[1].model_dump(
        exclude={"columns"}
    )
    assert list(tables[0].columns) == list(tables[1].columns)
    for name, column in tables[0].columns.items():
        other = tables[1].columns[name]
        if name in mapped:
            assert column.model_dump(exclude={"map"}) == other.model_dump(
                exclude={"map"}
            ), name
        elif name != VALUE:
            assert column == other, name


@pytest.mark.parametrize("split", SPLIT_SHEETS)
def test_the_tables_of_a_sheet_build_each_of_its_figures_once_between_them(
    tmp_path: Path, split: tuple[str, ...]
) -> None:
    # From one fixture, as each reads one sheet, every period's cell it gives,
    # less those of the columns before and after its periods, built by one
    # table or another, so nothing is passed over by all
    first = split[0]
    raws = [fixtures(asset=asset)[KEY] for asset in split]
    parts = [
        sorted(path.relative_to(raw) for path in raw.rglob("*") if path.is_file())
        for raw in raws
    ]
    source = declared_source(asset=first)
    read = read_sheets(path=served(raw=raws[0], into=tmp_path), source=source).collect()
    ids = id_headers(table=declared_table(asset=first))
    after = tuple(after_periods_of(source=source) or ())
    before = before_periods_of(source=source) or ()
    periods = [
        name
        for name in read.columns
        if name not in ids
        and not name.startswith(after)
        and not any(reads_as(text=name, pattern=part) for part in before)
    ]
    given = read.select(periods).unpivot().drop_nulls()

    for raw, held in zip(raws[1:], parts[1:], strict=True):
        assert held == parts[0]
        for part in held:
            assert (raw / part).read_bytes() == (raws[0] / part).read_bytes(), part
    assert sum(every_key(asset=asset).height for asset in split) == given.height


# Live table 1000's completions by tenure, and by tenure and funding stream
AFFORDABLE_HOMES = (
    "mhclg.affordable_homes_by_tenure",
    "mhclg.affordable_homes_by_tenure_and_funding_stream",
)


def test_both_affordable_homes_tables_declare_a_tenure_year_and_count_alike() -> None:
    # A copy in each declaration, so a tenure added to one is added to the other
    by_tenure, by_stream = (
        declared_table(asset=asset).columns for asset in AFFORDABLE_HOMES
    )

    for name in ("tenure", PERIOD, VALUE):
        assert by_tenure[name] == by_stream[name], name


# RFS0104's goods lifted and goods moved, whose shorthand differs by the mark
# of a figure below 1, which the goods lifted alone write
ROAD_GOODS = (
    "dft.road_goods_lifted_by_commodity",
    "dft.road_goods_moved_by_commodity",
)
BELOW_ONE = "[low]"


def test_the_road_goods_are_declared_alike_but_for_bounds_and_figures_below_1() -> None:
    _alike_but(first=ROAD_GOODS[0], second=ROAD_GOODS[1], unlike=BOUNDS_AND_NULLS)
    _one_null_more(first=ROAD_GOODS[0], second=ROAD_GOODS[1], null=BELOW_ONE)


# The rough sleeping snapshot, whose totals give [z] for an authority's code
ROUGH_SLEEPING = "mhclg.people_sleeping_rough_by_local_authority"
NOT_APPLICABLE = "[z]"


def test_the_rough_sleeping_totals_are_told_apart_by_their_region() -> None:
    # England's, London's, the rest of England's and each region's, each
    # keeping [z] as its code, as the key holds it, and named by its region,
    # as no other total of its year is; and each authority by its own code
    built = every_key(asset=ROUGH_SLEEPING)
    total = pl.col("local_authority_code") == NOT_APPLICABLE
    totals = built.filter(total)
    authorities = built.filter(~total)

    assert totals["local_authority"].null_count() == totals.height
    assert totals.select("region", PERIOD).is_unique().all()
    assert totals.height > totals[PERIOD].n_unique()
    assert authorities["local_authority"].null_count() == 0
    codes = authorities["local_authority_code"]
    assert all(each[1:3] == FAKE_CODE for each in codes)


# DCMS's visits by month and by quarter, two sheets of one workbook, and
# Defra's agri-environment actions, whose every figure is written as text
MUSEUM_VISITS = (
    "dcms.museum_and_gallery_visits_monthly",
    "dcms.museum_and_gallery_visits_quarterly",
)
ACTIONS = "defra.agri_environment_area_by_action"
# The quarter the visits' fixture heads revised, as the real sheet heads
# July - September 2020 (Q2) [r], and how it heads it
HEADED_REVISED = "April - June 2026"
HEADED_REVISED_CELL = f"{HEADED_REVISED} (Q1) [r]"
# How the actions' fixture writes its largest figure, and the number it is
LARGEST_WRITTEN = "1,004,592"
LARGEST = 1_004_592


def test_quarterly_visits_are_declared_as_the_monthly_but_for_their_period() -> None:
    # A copy in each declaration, as a declaration cannot leave its columns to
    # another; so a change to one is made to the other. The quarters, headed
    # as no dtype reads, are text, and some of their figures are written as
    # text with their revision's mark, which is kept beside the value
    monthly, quarterly = (declared_table(asset=asset) for asset in MUSEUM_VISITS)
    sources = [declared_source(asset=asset) for asset in MUSEUM_VISITS]
    written = (SHEET, FIGURE_COMMAS, REVISION_MARKS)
    rest = [
        {param: value for param, value in source.params.items() if param not in written}
        for source in sources
    ]

    assert quarterly.primary_key == monthly.primary_key
    assert list(quarterly.columns) == [*monthly.columns, MARKED_REVISED]
    for name, column in monthly.columns.items():
        if name != PERIOD:
            assert quarterly.columns[name] == column, name
    assert sources[0].model_dump(exclude={"params"}) == sources[1].model_dump(
        exclude={"params"}
    )
    assert rest[0] == rest[1]


def test_the_visits_by_quarter_flag_each_figure_their_fixture_marks_revised() -> None:
    # Two by their cells, as the real sheet marks two, each built as its
    # number, one of them in the quarter whose header is marked, each of whose
    # figures is flagged too; every other figure's flag false
    content = (fixtures(asset=MUSEUM_VISITS[1])[KEY] / ODS_CONTENT).read_text(
        encoding="utf-8"
    )
    built = every_key(asset=MUSEUM_VISITS[1])
    headed = pl.col(PERIOD) == HEADED_REVISED
    marked = built.filter(pl.col(MARKED_REVISED))

    assert HEADED_REVISED_CELL in content
    assert marked.filter(~headed).select("museum", VALUE).rows() == [
        ("Synthetic museum [Note 3]", 61_995),
    ]
    assert built.filter(headed).height > 1
    assert marked.filter(headed).height == built.filter(headed).height
    assert ("Synthetic museum [Note 3]", 55_253) in marked.filter(headed).select(
        "museum", VALUE
    ).rows()
    assert built[MARKED_REVISED].null_count() == 0


def test_the_actions_fixture_writes_each_figure_as_text_as_its_sheet_does() -> None:
    # No figure a number, and those of thousands with commas between them
    content = (fixtures(asset=ACTIONS)[KEY] / ODS_CONTENT).read_text(encoding="utf-8")
    sheet = content.partition(
        f'table:name="{declared_source(asset=ACTIONS).params[SHEET]}"'
    )[2]

    assert 'office:value-type="float"' not in sheet
    assert LARGEST_WRITTEN in sheet
    assert LARGEST in every_key(asset=ACTIONS)[VALUE].to_list()

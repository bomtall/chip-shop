import itertools
import shutil
from dataclasses import dataclass
from typing import TYPE_CHECKING
from xml.etree import ElementTree as ET

import polars as pl
import pytest

from fryer.clean.rolling_periods import YEAR_DIGITS
from fryer.clean.sheet_cells import sheet_cells
from fryer.clean.sheet_periods import UNIT_CLOSES, UNIT_OPENS
from fryer.clean.sheet_table import read_table_past_blanks
from fryer.core.fetch_pattern import FetchPattern
from fryer.core.header_blanks import header_blanks_of
from fryer.core.quarter_cells import QUARTERS_FROM, quarter_cells_of
from fryer.core.sheet_layout import (
    PERIOD,
    PERIOD_UNIT,
    SHEET,
    TITLE,
    VALUE,
    Cell,
    cell_at,
    layout_of,
    rolling_periods_of,
)
from fryer.core.workbook import WorkbookFormat, open_workbook
from fryer.fetch.named_file import WantedTable, wanted_of
from tests.clean.sheet_tables import read_sheet_table
from tests.core.declarations import POUNDS_MILLION
from tests.core.workbooks import MAIN, Sheet, Value, xls
from tests.examples.golden import (
    ASSETS,
    build,
    collected,
    declaration,
    declared_source,
    declared_table,
    every_key,
    fixtures,
    read_golden,
)
from tests.examples.zipped import served
from tests.fetch.ons_pages import XLS, XLSX

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.workbook import Workbook

DATASETS = [
    asset
    for asset in ASSETS
    if (source := declaration(asset=asset).source) is not None
    and source.fetch == FetchPattern.ONS_DATASET
]
KEY = "all"
SITE = "https://www.ons.gov.uk/"
# Every fixture's first sheet, its cover or its contents, is of a synthetic
# workbook, invented for these tests
FAKE = "Synthetic "
FAKE_SOURCE = "Source: synthetic data"


@dataclass(frozen=True, kw_only=True)
class Sheets:
    # How a fixture lays out its workbook's sheets, named and ordered as the
    # real one's, though some of its tables are left out: every sheet before
    # the table read, the first its cover or its contents, and how many follow
    # it
    first: tuple[str, ...]
    after: int


# The real-time indicators laid out as 16.1b's eight are: a cover, contents
# and notes, then the table read and another beside it
COVER = "Cover"
REAL_TIME = Sheets(first=(COVER, "Contents", "Notes"), after=1)
# The House Price Index's tables and the long tables of student migration on
# sheets named by number, as their real workbooks order them, after their
# cover, contents and notes: a fixture holds those of the numbered sheets it
# reads, or those another sheet's table may be put on as a release numbers
# them otherwise


def _numbered(*, cover: str, numbers: tuple[str, ...], read: str) -> Sheets:
    before = numbers.index(read)
    return Sheets(
        first=(cover, "Contents", "Notes", *numbers[:before]),
        after=len(numbers) - before - 1,
    )


HPI = "Cover sheet"
STUDENTS = ("11", "12", "13", "14", "17", "18", "19", "20")


# The foreign direct investment workbooks: a cover, contents and notes, then
# the table read, which the real ones follow with their other tables, and the
# list of the countries in each area
DIRECT_INVESTMENT = Sheets(first=("Cover_sheet", "Contents", "Notes"), after=1)
# The workbooks of firm-level labour productivity, margins and markups, and
# business dynamism: a cover, contents and notes, then the table read, the
# real ones' other tables left out
UNITS = Sheets(first=("Cover sheet", "Contents", "Notes"), after=0)
# The housing analysis team's affordability workbooks: contents, metadata and
# terms, then a table a sheet, the last read
AFFORDABILITY = ("Contents", "Metadata", "Terms and Conditions")
# The labour market tables the ONS publishes as XLS alone, A02 SA, A05 SA and
# HOUR01 SA, each a workbook of a note, then a sheet each of people, men and
# women, each read by a declaration of its own, as the real ones are laid out,
# but for A02 SA's sheet of annual averages after them, left out
SEXES = ("People", "Men", "Women")


def _by_sex(*, read: str) -> Sheets:
    before = SEXES.index(read)
    return Sheets(first=("Note", *SEXES[:before]), after=len(SEXES) - before - 1)


# The workforce jobs tables, JOBS01 a workbook of its one sheet and JOBS02 of
# six, of workforce, employee and self-employment jobs, each not seasonally
# adjusted and adjusted, each read by a declaration of its own, with no cover
# or note before them, as the real ones are laid out
INDUSTRY_SHEETS = ("WFJ NSA", "WFJ SA", "EJ NSA", "EJ SA", "SEJ NSA", "SEJ SA")


def _by_industry(*, read: str) -> Sheets:
    before = INDUSTRY_SHEETS.index(read)
    return Sheets(
        first=INDUSTRY_SHEETS[:before], after=len(INDUSTRY_SHEETS) - before - 1
    )


# Each of the others by every sheet before the table read
LAYOUTS = {
    "ons.actual_weekly_hours_worked_by_men": _by_sex(read="Men"),
    "ons.actual_weekly_hours_worked_by_people": _by_sex(read="People"),
    "ons.actual_weekly_hours_worked_by_women": _by_sex(read="Women"),
    "ons.automotive_fuel_spending": REAL_TIME,
    "ons.average_house_prices": _numbered(cover=HPI, numbers=("2",), read="2"),
    "ons.business_insights_trading_status": Sheets(
        first=("Read me", "Table of Contents", "Notes (3)"), after=1
    ),
    "ons.cpi_contributions_by_import_intensity": Sheets(
        first=("Contents", "CPIH Contributions"), after=0
    ),
    "ons.cpih_contributions_by_import_intensity": Sheets(first=("Contents",), after=1),
    "ons.direct_debit_failure_rates": REAL_TIME,
    "ons.dwelling_stock_by_tenure": Sheets(first=("Contents", "Notes"), after=1),
    "ons.economic_activity_by_age_of_men": _by_sex(read="Men"),
    "ons.economic_activity_by_age_of_people": _by_sex(read="People"),
    "ons.economic_activity_by_age_of_women": _by_sex(read="Women"),
    "ons.economic_activity_of_men": _by_sex(read="Men"),
    "ons.economic_activity_of_people": _by_sex(read="People"),
    "ons.economic_activity_of_women": _by_sex(read="Women"),
    "ons.employee_jobs_by_industry_not_seasonally_adjusted": _by_industry(
        read="EJ NSA"
    ),
    "ons.employee_jobs_by_industry_seasonally_adjusted": _by_industry(read="EJ SA"),
    "ons.employees_by_firm_labour_productivity_constant_prices": UNITS,
    "ons.employees_by_firm_labour_productivity_current_prices": UNITS,
    "ons.energy_performance_certificates_for_existing_homes": REAL_TIME,
    "ons.firm_entry_and_exit_rates": UNITS,
    "ons.firm_entry_and_exit_rates_by_industry": UNITS,
    "ons.firm_exit_rates_by_age": UNITS,
    "ons.firm_intermediate_consumption_markups_by_industry": UNITS,
    "ons.firm_labour_markups_by_industry": UNITS,
    "ons.firm_labour_productivity": UNITS,
    "ons.firm_labour_productivity_by_age_band": UNITS,
    "ons.firm_labour_productivity_by_broad_industry": UNITS,
    "ons.firm_labour_productivity_by_employment_band": UNITS,
    "ons.firm_labour_productivity_by_eu_ownership": UNITS,
    "ons.firm_labour_productivity_by_industry_section": UNITS,
    "ons.firm_labour_productivity_by_industry_section_and_employment_band": UNITS,
    "ons.firm_labour_productivity_by_ownership": UNITS,
    "ons.firm_labour_productivity_by_three_digit_industry": UNITS,
    "ons.firm_labour_productivity_by_two_digit_industry": UNITS,
    "ons.firm_labour_productivity_by_two_digit_industry_and_employment_band": UNITS,
    "ons.firm_labour_productivity_distribution_employment_weighted": UNITS,
    "ons.firm_labour_productivity_distribution_firm_weighted": UNITS,
    "ons.firm_profit_margins_by_industry": UNITS,
    "ons.firm_survival_by_birth_cohort": UNITS,
    "ons.firm_survival_by_industry_and_birth_cohort": UNITS,
    "ons.firms_by_labour_productivity_constant_prices": UNITS,
    "ons.firms_by_labour_productivity_current_prices": UNITS,
    "ons.gas_system_average_price": REAL_TIME,
    "ons.house_price_annual_change": _numbered(cover=HPI, numbers=("3", "7"), read="3"),
    "ons.house_price_annual_change_cash_and_mortgage": _numbered(
        cover=HPI, numbers=("6",), read="6"
    ),
    "ons.house_price_annual_change_first_time_and_former_owner": _numbered(
        cover=HPI, numbers=("4",), read="4"
    ),
    "ons.house_price_annual_change_new_and_pre_owned": _numbered(
        cover=HPI, numbers=("5",), read="5"
    ),
    "ons.house_price_index": _numbered(cover=HPI, numbers=("1", "3"), read="1"),
    "ons.house_price_monthly_change": _numbered(
        cover=HPI, numbers=("3", "7"), read="7"
    ),
    "ons.house_prices_cash_and_mortgage": _numbered(
        cover=HPI, numbers=("6",), read="6"
    ),
    "ons.house_prices_first_time_and_former_owner": _numbered(
        cover=HPI, numbers=("4",), read="4"
    ),
    "ons.house_prices_new_and_pre_owned": _numbered(
        cover=HPI, numbers=("5",), read="5"
    ),
    "ons.housing_purchase_affordability_by_local_authority": Sheets(
        first=AFFORDABILITY, after=0
    ),
    "ons.housing_purchase_affordability_by_region": Sheets(
        first=(*AFFORDABILITY, "3a"), after=0
    ),
    "ons.inward_direct_investment_earnings_by_area_and_country": DIRECT_INVESTMENT,
    "ons.inward_direct_investment_earnings_by_area_country_and_component": (
        DIRECT_INVESTMENT
    ),
    "ons.inward_direct_investment_earnings_by_area_country_and_industry": (
        DIRECT_INVESTMENT
    ),
    "ons.inward_direct_investment_earnings_by_component": DIRECT_INVESTMENT,
    "ons.inward_direct_investment_flows_by_area_and_country": DIRECT_INVESTMENT,
    "ons.inward_direct_investment_flows_by_area_country_and_component": (
        DIRECT_INVESTMENT
    ),
    "ons.inward_direct_investment_flows_by_area_country_and_industry": (
        DIRECT_INVESTMENT
    ),
    "ons.inward_direct_investment_flows_by_component": DIRECT_INVESTMENT,
    "ons.inward_direct_investment_positions_by_area_and_country": DIRECT_INVESTMENT,
    "ons.inward_direct_investment_positions_by_area_country_and_component": (
        DIRECT_INVESTMENT
    ),
    "ons.inward_direct_investment_positions_by_area_country_and_industry": (
        DIRECT_INVESTMENT
    ),
    "ons.inward_direct_investment_positions_by_component": DIRECT_INVESTMENT,
    "ons.outward_direct_investment_earnings_by_area_and_country": DIRECT_INVESTMENT,
    "ons.outward_direct_investment_earnings_by_area_country_and_component": (
        DIRECT_INVESTMENT
    ),
    "ons.outward_direct_investment_earnings_by_area_country_and_industry": (
        DIRECT_INVESTMENT
    ),
    "ons.outward_direct_investment_earnings_by_component": DIRECT_INVESTMENT,
    "ons.outward_direct_investment_flows_by_area_and_country": DIRECT_INVESTMENT,
    "ons.outward_direct_investment_flows_by_area_country_and_component": (
        DIRECT_INVESTMENT
    ),
    "ons.outward_direct_investment_flows_by_area_country_and_industry": (
        DIRECT_INVESTMENT
    ),
    "ons.outward_direct_investment_flows_by_component": DIRECT_INVESTMENT,
    "ons.outward_direct_investment_positions_by_area_and_country": DIRECT_INVESTMENT,
    "ons.outward_direct_investment_positions_by_area_country_and_component": (
        DIRECT_INVESTMENT
    ),
    "ons.outward_direct_investment_positions_by_area_country_and_industry": (
        DIRECT_INVESTMENT
    ),
    "ons.outward_direct_investment_positions_by_component": DIRECT_INVESTMENT,
    "ons.potential_redundancies": REAL_TIME,
    "ons.private_rental_affordability_by_local_authority": Sheets(
        first=(*AFFORDABILITY, "Table 3"), after=0
    ),
    "ons.private_rents": Sheets(first=("Cover sheet", "Contents", "Notes"), after=0),
    "ons.producer_price_indices": Sheets(
        first=("Cover sheet", "Contents", "Notes", "Description", "Weights"), after=0
    ),
    "ons.region_to_region_payment_flows": Sheets(
        first=("Cover Sheet", "Contents"), after=1
    ),
    "ons.retail_footfall_by_region": REAL_TIME,
    "ons.revolut_card_spending_by_sector": REAL_TIME,
    "ons.rightmove_new_listings": REAL_TIME,
    "ons.self_employment_jobs_by_industry_not_seasonally_adjusted": _by_industry(
        read="SEJ NSA"
    ),
    "ons.self_employment_jobs_by_industry_seasonally_adjusted": _by_industry(
        read="SEJ SA"
    ),
    "ons.ship_visits_to_major_ports": REAL_TIME,
    "ons.student_migration_dependant_visa_by_age_and_sex": _numbered(
        cover="Cover Sheet", numbers=STUDENTS, read="20"
    ),
    "ons.student_migration_dependant_visa_by_nationality": _numbered(
        cover="Cover Sheet", numbers=STUDENTS, read="14"
    ),
    "ons.student_migration_eu_by_age_and_sex": _numbered(
        cover="Cover Sheet", numbers=STUDENTS, read="18"
    ),
    "ons.student_migration_eu_by_nationality": _numbered(
        cover="Cover Sheet", numbers=STUDENTS, read="12"
    ),
    "ons.student_migration_non_eu_by_age_and_sex": _numbered(
        cover="Cover Sheet", numbers=STUDENTS, read="17"
    ),
    "ons.student_migration_non_eu_by_nationality": _numbered(
        cover="Cover Sheet", numbers=STUDENTS, read="11"
    ),
    "ons.student_migration_study_visa_by_age_and_sex": _numbered(
        cover="Cover Sheet", numbers=STUDENTS, read="19"
    ),
    "ons.student_migration_study_visa_by_nationality": _numbered(
        cover="Cover Sheet", numbers=STUDENTS, read="13"
    ),
    "ons.subnational_trade": Sheets(
        first=("Cover Notes", "Data Notes", "Table of Contents", "Table 1 Total Trade"),
        after=1,
    ),
    "ons.textkernel_new_online_job_adverts_by_region": REAL_TIME,
    "ons.uk_flights": REAL_TIME,
    "ons.workforce_jobs": Sheets(first=(), after=0),
    "ons.workforce_jobs_by_industry_not_seasonally_adjusted": _by_industry(
        read="WFJ NSA"
    ),
    "ons.workforce_jobs_by_industry_seasonally_adjusted": _by_industry(read="WFJ SA"),
}
# The labour market tables published as XLS alone, each workbook by how its
# file's name starts, each of its tables read from a sheet of its own, with
# a column of periods of three months running
LABOUR_MARKET = [
    asset
    for asset in DATASETS
    if declared_source(asset=asset).params["filename_suffix"] == ".xls"
]
WORKBOOKS = {
    str(declared_source(asset=asset).params["filename_prefix"]): tuple(
        each
        for each in LABOUR_MARKET
        if declared_source(asset=each).params["filename_prefix"]
        == declared_source(asset=asset).params["filename_prefix"]
    )
    for asset in LABOUR_MARKET
}
# Those of the Labour Force Survey, a column of periods of three months
# running, and those of workforce jobs, a column of quarters
SURVEYED = [
    asset
    for asset in LABOUR_MARKET
    if rolling_periods_of(source=declared_source(asset=asset)) is not None
]
WORKFORCE_JOBS = [
    asset
    for asset in LABOUR_MARKET
    if quarter_cells_of(source=declared_source(asset=asset)) is not None
]
# How the column of each one's periods is named
PERIOD_COLUMN = "period"
QUARTER_COLUMN = "quarter"
# How long a quarter is as its cell writes it, less any note or mark, Mar 19
QUARTER_WRITTEN = len("Mar 19")
# What each sheet of a workbook may say apart from its others: its name, and,
# of JOBS02's sheets, headed alike, how its title reads and the year of its
# first quarter
OWN_PARAMS = {"jobs02": (SHEET, TITLE, QUARTERS_FROM)}
SHEET_ALONE = (SHEET,)
# A cell of a workbook's parts, its value, and the type of one holding text
CELL, HELD, TEXT = f"{{{MAIN}}}c", f"{{{MAIN}}}v", "s"
GAS = "ons.gas_system_average_price"
BICS = "ons.business_insights_trading_status"
# The survey's smallest band of size, which it writes with a space after it in
# the waves from 139, as its fixture's shared strings hold each, and the one
# name it is read to
SMALLEST, SPACED, BAND = "0 - 9", "0 - 9 ", "0_to_9"
# Excel writes 1.7004 as the double nearest it, to 17 significant digits
WRITTEN, READ = "1.7003999999999999", 1.7004
# The foreign direct investment tables, outward and inward: those of a column
# a year, each heading its years with the unit its figures are in, and the
# long ones, a row for each area or country and year and a column a component
# or an industry, each heading its columns so
DIRECT_INVESTMENT_TABLES = [
    asset for asset in DATASETS if "_direct_investment_" in asset
]
LONG = "_by_area_country_and_"
BY_YEAR = [asset for asset in DIRECT_INVESTMENT_TABLES if LONG not in asset]
LONG_TABLES = [asset for asset in DIRECT_INVESTMENT_TABLES if LONG in asset]
BY_INDUSTRY = [asset for asset in LONG_TABLES if asset.endswith("_industry")]
# The outward tables by component, each mirrored by an inward one
OUTWARD, INWARD = "ons.outward_", "ons.inward_"
OUTWARD_BY_COMPONENT = [
    asset
    for asset in LONG_TABLES
    if asset.startswith(OUTWARD) and asset.endswith("_component")
]
# The tables that name each row's continent, area and economy; the columns
# that name them, the year a long table gives a row for each, and a long
# table's total, its last column
ECONOMY = "economy"
BY_AREA = [
    asset
    for asset in DIRECT_INVESTMENT_TABLES
    if ECONOMY in declared_table(asset=asset).columns
]
ROW, YEAR, TOTAL = ("continent", "area", ECONOMY), "year", "total"
# The economy of a row that is the whole of an area or a continent
WHOLE = "All"
# Inward table 2.1, whose last year is headed with no space before its unit,
# as its fixture's is, and the years its fixture gives
INWARD_FLOWS = "ons.inward_direct_investment_flows_by_area_and_country"
NO_SPACE, NO_UNIT = f"2025({POUNDS_MILLION})", "2025"
FIXTURE_YEARS = {2022, 2023, 2024, 2025}
# The tables headed over a row of units: the firm-level labour productivity
# workbook's seventeen, the margins and markups workbook's three and the
# business dynamism workbook's five
OVER_UNITS = [
    asset
    for asset in DATASETS
    if layout_of(source=declared_source(asset=asset)).units_row
]
# The productivity workbook's eleven tables of averages and percentiles, a row
# for each year and whatever else it is by and a column a measure, and the two
# columns each bounds
PRODUCTIVITY = "ons.firm_labour_productivity"
BY_MEASURE = [
    asset
    for asset in OVER_UNITS
    if asset.startswith(PRODUCTIVITY) and "_distribution_" not in asset
]
BOUNDED = ["employees", "p50_cp_ew"]
# Its four tables of employees and firms by band of productivity, a column a
# year, and its two distributions, a column a percentile, each a pair headed
# alike, so known apart by their titles
BY_BAND = [asset for asset in OVER_UNITS if "labour_productivity_c" in asset]
DISTRIBUTIONS = [asset for asset in OVER_UNITS if "_distribution_" in asset]
# The dynamism workbook's tables of survival, a column a birth cohort; the
# one by cohort alone, its last cohort, as its fixture heads it, and that
# cohort headed with a provisional mark, as a release may head it
SURVIVAL = [asset for asset in OVER_UNITS if "_survival_" in asset]
BY_COHORT = "ons.firm_survival_by_birth_cohort"
LAST_COHORT = '<c r="E5"><v>2021</v></c>'
MARKED_COHORT = "2021 [p]"


def _workbook(*, asset: str, tmp_path: Path) -> Workbook:
    zipped = served(raw=fixtures(asset=asset)[KEY], into=tmp_path)
    return open_workbook(data=zipped.read_bytes())


def _sheets(*, asset: str, tmp_path: Path) -> list[str]:
    return _workbook(asset=asset, tmp_path=tmp_path).reader.sheet_names


def _sheet_read(*, asset: str) -> str:
    return layout_of(source=declared_source(asset=asset)).sheet


def _area_table(*, asset: str) -> str:
    # The table of a column a year by area and main country of a long table's
    # measure, flows, positions or earnings, and direction
    return f"{asset.partition(LONG)[0]}_by_area_and_country"


def _column(*, cell: str) -> int:
    # The column of a cell of a sheet's XML, by its reference, r="E195"
    return cell_at(reference=cell.partition('"')[2].partition('"')[0]).column


def test_the_datasets_an_ons_page_links_to() -> None:
    assert DATASETS == [
        "ons.actual_weekly_hours_worked_by_men",
        "ons.actual_weekly_hours_worked_by_people",
        "ons.actual_weekly_hours_worked_by_women",
        "ons.automotive_fuel_spending",
        "ons.average_house_prices",
        "ons.business_insights_trading_status",
        "ons.cpi_contributions_by_import_intensity",
        "ons.cpih_contributions_by_import_intensity",
        "ons.direct_debit_failure_rates",
        "ons.dwelling_stock_by_tenure",
        "ons.economic_activity_by_age_of_men",
        "ons.economic_activity_by_age_of_people",
        "ons.economic_activity_by_age_of_women",
        "ons.economic_activity_of_men",
        "ons.economic_activity_of_people",
        "ons.economic_activity_of_women",
        "ons.employee_jobs_by_industry_not_seasonally_adjusted",
        "ons.employee_jobs_by_industry_seasonally_adjusted",
        "ons.employees_by_firm_labour_productivity_constant_prices",
        "ons.employees_by_firm_labour_productivity_current_prices",
        "ons.energy_performance_certificates_for_existing_homes",
        "ons.firm_entry_and_exit_rates",
        "ons.firm_entry_and_exit_rates_by_industry",
        "ons.firm_exit_rates_by_age",
        "ons.firm_intermediate_consumption_markups_by_industry",
        "ons.firm_labour_markups_by_industry",
        "ons.firm_labour_productivity",
        "ons.firm_labour_productivity_by_age_band",
        "ons.firm_labour_productivity_by_broad_industry",
        "ons.firm_labour_productivity_by_employment_band",
        "ons.firm_labour_productivity_by_eu_ownership",
        "ons.firm_labour_productivity_by_industry_section",
        "ons.firm_labour_productivity_by_industry_section_and_employment_band",
        "ons.firm_labour_productivity_by_ownership",
        "ons.firm_labour_productivity_by_three_digit_industry",
        "ons.firm_labour_productivity_by_two_digit_industry",
        "ons.firm_labour_productivity_by_two_digit_industry_and_employment_band",
        "ons.firm_labour_productivity_distribution_employment_weighted",
        "ons.firm_labour_productivity_distribution_firm_weighted",
        "ons.firm_profit_margins_by_industry",
        "ons.firm_survival_by_birth_cohort",
        "ons.firm_survival_by_industry_and_birth_cohort",
        "ons.firms_by_labour_productivity_constant_prices",
        "ons.firms_by_labour_productivity_current_prices",
        "ons.gas_system_average_price",
        "ons.house_price_annual_change",
        "ons.house_price_annual_change_cash_and_mortgage",
        "ons.house_price_annual_change_first_time_and_former_owner",
        "ons.house_price_annual_change_new_and_pre_owned",
        "ons.house_price_index",
        "ons.house_price_monthly_change",
        "ons.house_prices_cash_and_mortgage",
        "ons.house_prices_first_time_and_former_owner",
        "ons.house_prices_new_and_pre_owned",
        "ons.housing_purchase_affordability_by_local_authority",
        "ons.housing_purchase_affordability_by_region",
        "ons.inward_direct_investment_earnings_by_area_and_country",
        "ons.inward_direct_investment_earnings_by_area_country_and_component",
        "ons.inward_direct_investment_earnings_by_area_country_and_industry",
        "ons.inward_direct_investment_earnings_by_component",
        "ons.inward_direct_investment_flows_by_area_and_country",
        "ons.inward_direct_investment_flows_by_area_country_and_component",
        "ons.inward_direct_investment_flows_by_area_country_and_industry",
        "ons.inward_direct_investment_flows_by_component",
        "ons.inward_direct_investment_positions_by_area_and_country",
        "ons.inward_direct_investment_positions_by_area_country_and_component",
        "ons.inward_direct_investment_positions_by_area_country_and_industry",
        "ons.inward_direct_investment_positions_by_component",
        "ons.outward_direct_investment_earnings_by_area_and_country",
        "ons.outward_direct_investment_earnings_by_area_country_and_component",
        "ons.outward_direct_investment_earnings_by_area_country_and_industry",
        "ons.outward_direct_investment_earnings_by_component",
        "ons.outward_direct_investment_flows_by_area_and_country",
        "ons.outward_direct_investment_flows_by_area_country_and_component",
        "ons.outward_direct_investment_flows_by_area_country_and_industry",
        "ons.outward_direct_investment_flows_by_component",
        "ons.outward_direct_investment_positions_by_area_and_country",
        "ons.outward_direct_investment_positions_by_area_country_and_component",
        "ons.outward_direct_investment_positions_by_area_country_and_industry",
        "ons.outward_direct_investment_positions_by_component",
        "ons.potential_redundancies",
        "ons.private_rental_affordability_by_local_authority",
        "ons.private_rents",
        "ons.producer_price_indices",
        "ons.region_to_region_payment_flows",
        "ons.retail_footfall_by_region",
        "ons.revolut_card_spending_by_sector",
        "ons.rightmove_new_listings",
        "ons.self_employment_jobs_by_industry_not_seasonally_adjusted",
        "ons.self_employment_jobs_by_industry_seasonally_adjusted",
        "ons.ship_visits_to_major_ports",
        "ons.student_migration_dependant_visa_by_age_and_sex",
        "ons.student_migration_dependant_visa_by_nationality",
        "ons.student_migration_eu_by_age_and_sex",
        "ons.student_migration_eu_by_nationality",
        "ons.student_migration_non_eu_by_age_and_sex",
        "ons.student_migration_non_eu_by_nationality",
        "ons.student_migration_study_visa_by_age_and_sex",
        "ons.student_migration_study_visa_by_nationality",
        "ons.subnational_trade",
        "ons.textkernel_new_online_job_adverts_by_region",
        "ons.uk_flights",
        "ons.workforce_jobs",
        "ons.workforce_jobs_by_industry_not_seasonally_adjusted",
        "ons.workforce_jobs_by_industry_seasonally_adjusted",
    ]
    assert list(LAYOUTS) == DATASETS


@pytest.mark.parametrize("asset", DATASETS)
def test_each_reads_the_page_its_terms_are_on_from_the_ons_alone(asset: str) -> None:
    # The dataset's page, whose footer states the licence its files are under
    source = declared_source(asset=asset)

    assert source.url == source.terms
    assert source.url is not None
    assert source.url.startswith(SITE)
    assert source.hosts == ("www.ons.gov.uk",)


@pytest.mark.parametrize("asset", DATASETS)
def test_each_sources_params_are_those_its_fetch_reads(asset: str) -> None:
    # As its fetch reads them before a byte is fetched, so a param it does not
    # read, or one of another type, fails here and not on a night's run
    source = declared_source(asset=asset)

    wanted = wanted_of(source=source, model=WantedTable)

    assert (wanted.sheet, wanted.header) == (
        source.params["sheet"],
        source.params["header"],
    )


@pytest.mark.parametrize(
    "asset", [asset for asset in DATASETS if asset not in LABOUR_MARKET]
)
def test_each_reads_an_xlsx_file(asset: str) -> None:
    source = declared_source(asset=asset)

    assert source.params["media_type"] == XLSX
    assert source.params["filename_suffix"] == ".xlsx"


def test_the_labour_market_tables_read_an_xls_file() -> None:
    # As the ONS publishes them, served as application/vnd.ms-excel
    assert WORKBOOKS == {
        "a02sa": (
            "ons.economic_activity_of_men",
            "ons.economic_activity_of_people",
            "ons.economic_activity_of_women",
        ),
        "a05sa": (
            "ons.economic_activity_by_age_of_men",
            "ons.economic_activity_by_age_of_people",
            "ons.economic_activity_by_age_of_women",
        ),
        "hour01sa": (
            "ons.actual_weekly_hours_worked_by_men",
            "ons.actual_weekly_hours_worked_by_people",
            "ons.actual_weekly_hours_worked_by_women",
        ),
        "jobs01": ("ons.workforce_jobs",),
        "jobs02": (
            "ons.employee_jobs_by_industry_not_seasonally_adjusted",
            "ons.employee_jobs_by_industry_seasonally_adjusted",
            "ons.self_employment_jobs_by_industry_not_seasonally_adjusted",
            "ons.self_employment_jobs_by_industry_seasonally_adjusted",
            "ons.workforce_jobs_by_industry_not_seasonally_adjusted",
            "ons.workforce_jobs_by_industry_seasonally_adjusted",
        ),
    }
    assert sorted(SURVEYED + WORKFORCE_JOBS) == LABOUR_MARKET
    for asset in LABOUR_MARKET:
        assert declared_source(asset=asset).params["media_type"] == XLS, asset


@pytest.mark.parametrize("asset", DATASETS)
def test_no_fixture_is_of_a_real_workbook(asset: str, tmp_path: Path) -> None:
    # Said by its first sheet, its cover or its contents; or, in a workbook
    # of no cover, as the workforce jobs' are, by its first table's sheet,
    # whose title says so after the table's number, so the title its
    # declarations read still starts so
    workbook = _workbook(asset=asset, tmp_path=tmp_path)
    cover = sheet_cells(workbook=workbook, sheet=workbook.reader.sheet_names[0])

    title = cover.text(cell=Cell(row=1, column=1))
    source = cover.text(cell=Cell(row=3, column=1))
    assert title is not None
    if asset in WORKFORCE_JOBS:
        title = title.partition(" ")[2].lstrip()
    assert title.startswith(FAKE)
    assert source is not None
    assert source.startswith(FAKE_SOURCE)


@pytest.mark.parametrize("asset", DATASETS)
def test_each_fixture_holds_its_table_among_others_as_the_ons_lays_one_out(
    asset: str, tmp_path: Path
) -> None:
    # So the table read is found by its name among others, not by its place
    sheets = _sheets(asset=asset, tmp_path=tmp_path)
    expected = LAYOUTS[asset]
    read = sheets.index(_sheet_read(asset=asset))

    assert sheets[:read] == list(expected.first)
    assert len(sheets) - 1 - read == expected.after


def test_a_double_excel_writes_to_17_digits_is_kept_as_it_reads() -> None:
    sheet = fixtures(asset=GAS)[KEY] / "xl/worksheets/sheet4.xml"
    built = collected(asset=GAS, key=KEY, raw=fixtures(asset=GAS)[KEY])

    assert f"<v>{WRITTEN}</v>" in sheet.read_text(encoding="utf-8")
    assert built["sap_pence_per_kwh"][1] == READ


def test_a_band_the_survey_writes_with_a_space_after_it_is_one_band() -> None:
    # As the reader trims the space, which the map need not list
    raw = fixtures(asset=BICS)[KEY]
    strings = (raw / "xl/sharedStrings.xml").read_text(encoding="utf-8")
    bands = declared_table(asset=BICS).columns["industry_or_size_band"].map
    built = collected(asset=BICS, key=KEY, raw=raw)

    assert f">{SMALLEST}<" in strings
    assert f">{SPACED}<" in strings
    assert bands is not None
    assert SMALLEST in bands
    assert SPACED not in bands
    # One row of it a wave, under one name
    assert built.filter(pl.col("industry_or_size_band") == BAND).height == (
        built["wave"].n_unique()
    )


@pytest.mark.parametrize("asset", DATASETS)
def test_a_change_to_one_value_changes_the_hash(asset: str, tmp_path: Path) -> None:
    raw = fixtures(asset=asset)[KEY]
    changed = tmp_path / raw.name
    shutil.copytree(raw, changed)
    # Each fixture's sheets are its parts in order, sheet1.xml the first
    place = _sheets(asset=asset, tmp_path=tmp_path).index(_sheet_read(asset=asset)) + 1
    sheet = changed / f"xl/worksheets/sheet{place}.xml"
    lines = sheet.read_text(encoding="utf-8").splitlines(keepends=True)
    # The table's last number: a cell of a value, not of a string, in the last
    # row holding one, in the table's own columns, not a table's beside it
    header = layout_of(source=declared_source(asset=asset)).header
    table = declaration(asset=asset).table
    assert table is not None
    own = range(header.column, header.column + len(table.columns))
    last, at = next(
        (line, at)
        for line in reversed(range(len(lines)))
        for at, cell in reversed(list(enumerate(lines[line].split("<c "))))
        if "<v>" in cell and 't="s"' not in cell and _column(cell=cell) in own
    )
    cells = lines[last].split("<c ")
    before, _, rest = cells[at].partition("<v>")
    value, _, after = rest.partition("</v>")
    cells[at] = f"{before}<v>{int(float(value)) + 1}</v>{after}"
    lines[last] = "<c ".join(cells)
    sheet.write_text("".join(lines), encoding="utf-8")

    content = build(asset=asset, key=KEY, raw=changed, location=tmp_path / "store")

    assert content != read_golden(asset=asset).content[KEY]


def test_each_foreign_direct_investment_table_by_year_declares_its_unit_alike() -> None:
    # A copy in each declaration, as a declaration cannot leave its params to
    # another; so a change to one is made to the others. Each table's figures
    # are as large as it measures, so its bounds are its own
    first = declared_table(asset=BY_YEAR[0]).columns
    for asset in BY_YEAR:
        columns = declared_table(asset=asset).columns
        assert declared_source(asset=asset).params[PERIOD_UNIT] == POUNDS_MILLION, asset
        assert columns[PERIOD] == first[PERIOD], asset
        assert columns[VALUE].model_dump(exclude={"bounds"}) == first[VALUE].model_dump(
            exclude={"bounds"}
        ), asset


@pytest.mark.parametrize("asset", LONG_TABLES)
def test_each_long_foreign_direct_investment_table_reads_its_figures_alike(
    asset: str,
) -> None:
    # Each headed in pounds million, the unit read as part of its name, so a
    # column headed in another fails the build, and each read as the value of
    # the tables of a column a year is, whole, with the ONS's markers null
    value = declared_table(asset=BY_YEAR[0]).columns[VALUE]
    columns = declared_table(asset=asset).columns
    figures = {name: each for name, each in columns.items() if name not in (*ROW, YEAR)}

    for name, column in figures.items():
        assert column.source_name is not None
        assert column.source_name.endswith(f" ({POUNDS_MILLION})"), name
        assert column.model_dump(exclude={"bounds", "source_name"}) == (
            value.model_dump(exclude={"bounds", "source_name"})
        ), name


@pytest.mark.parametrize("asset", LONG_TABLES)
def test_each_long_foreign_direct_investment_table_names_its_rows_as_its_area_table(
    asset: str,
) -> None:
    # A row a year of each continent, area and economy its table by area and
    # main country gives, which they name alike, as the real releases do
    table = declared_table(asset=asset)
    area = declared_table(asset=_area_table(asset=asset)).columns

    assert table.primary_key == (*ROW, YEAR)
    for name in ROW:
        assert table.columns[name] == area[name], name
    assert table.columns[YEAR].dtype == area[PERIOD].dtype


@pytest.mark.parametrize("asset", LONG_TABLES)
def test_each_long_foreign_direct_investment_table_bounds_its_total_alone(
    asset: str,
) -> None:
    # Its total, the last column, is the figure its table by area and main
    # country gives for the same row and year, in the real releases, so it is
    # bounded alike, from that table's ten years; its parts are not
    columns = declared_table(asset=asset).columns
    area = declared_table(asset=_area_table(asset=asset)).columns

    assert list(columns)[-1] == TOTAL
    assert [name for name, column in columns.items() if column.bounds] == [TOTAL]
    assert columns[TOTAL].bounds == area[VALUE].bounds


def test_each_foreign_direct_investment_table_by_industry_lists_them_alike() -> None:
    # A copy in each declaration, outward and inward, flows, positions and
    # earnings, as each workbook lists the same eighteen industries and the
    # total; so a change to one is made to the others. Each total's bounds
    # are its own
    first = declared_table(asset=BY_INDUSTRY[0]).columns
    for asset in BY_INDUSTRY:
        columns = declared_table(asset=asset).columns
        assert list(columns) == list(first), asset
        for name, column in columns.items():
            assert column.model_dump(exclude={"bounds"}) == first[name].model_dump(
                exclude={"bounds"}
            ), (asset, name)


@pytest.mark.parametrize("asset", OUTWARD_BY_COMPONENT)
def test_each_foreign_direct_investment_table_by_component_names_them_as_inward(
    asset: str,
) -> None:
    # Each outward component mirrors an inward one, so they are named alike,
    # in the same order; their headers word each for its direction, so their
    # source names differ
    inward = asset.replace(OUTWARD, INWARD, 1)

    assert list(declared_table(asset=asset).columns) == list(
        declared_table(asset=inward).columns
    )


@pytest.mark.parametrize("asset", BY_AREA)
def test_no_economy_of_a_foreign_direct_investment_fixture_is_real(
    asset: str,
) -> None:
    built = every_key(asset=asset)

    assert all(each == WHOLE or each.startswith(FAKE) for each in built[ECONOMY])


def test_a_year_headed_with_no_space_before_its_unit_or_with_none_is_the_year(
    tmp_path: Path,
) -> None:
    # 2025(£ million), as inward table 2.1 heads its last year, builds as the
    # year 2025, and so does 2025 alone, as a release that leaves the unit out
    # would head it, to the same content
    raw = fixtures(asset=INWARD_FLOWS)[KEY]
    changed = tmp_path / raw.name
    shutil.copytree(raw, changed)
    strings = changed / "xl/sharedStrings.xml"
    text = strings.read_text(encoding="utf-8")
    assert f">{NO_SPACE}<" in text
    strings.write_text(
        text.replace(f">{NO_SPACE}<", f">{NO_UNIT}<", 1), encoding="utf-8"
    )

    content = build(
        asset=INWARD_FLOWS, key=KEY, raw=changed, location=tmp_path / "store"
    )

    assert set(every_key(asset=INWARD_FLOWS)[PERIOD]) == FIXTURE_YEARS
    assert content == read_golden(asset=INWARD_FLOWS).content[KEY]


def test_the_tables_headed_over_a_row_of_units() -> None:
    assert OVER_UNITS == [
        "ons.employees_by_firm_labour_productivity_constant_prices",
        "ons.employees_by_firm_labour_productivity_current_prices",
        "ons.firm_entry_and_exit_rates",
        "ons.firm_entry_and_exit_rates_by_industry",
        "ons.firm_exit_rates_by_age",
        "ons.firm_intermediate_consumption_markups_by_industry",
        "ons.firm_labour_markups_by_industry",
        "ons.firm_labour_productivity",
        "ons.firm_labour_productivity_by_age_band",
        "ons.firm_labour_productivity_by_broad_industry",
        "ons.firm_labour_productivity_by_employment_band",
        "ons.firm_labour_productivity_by_eu_ownership",
        "ons.firm_labour_productivity_by_industry_section",
        "ons.firm_labour_productivity_by_industry_section_and_employment_band",
        "ons.firm_labour_productivity_by_ownership",
        "ons.firm_labour_productivity_by_three_digit_industry",
        "ons.firm_labour_productivity_by_two_digit_industry",
        "ons.firm_labour_productivity_by_two_digit_industry_and_employment_band",
        "ons.firm_labour_productivity_distribution_employment_weighted",
        "ons.firm_labour_productivity_distribution_firm_weighted",
        "ons.firm_profit_margins_by_industry",
        "ons.firm_survival_by_birth_cohort",
        "ons.firm_survival_by_industry_and_birth_cohort",
        "ons.firms_by_labour_productivity_constant_prices",
        "ons.firms_by_labour_productivity_current_prices",
    ]
    assert (len(BY_MEASURE), len(BY_BAND), len(DISTRIBUTIONS), len(SURVIVAL)) == (
        11,
        4,
        2,
        2,
    )


@pytest.mark.parametrize("asset", OVER_UNITS)
def test_each_column_over_a_row_of_units_is_declared_with_its_unit(asset: str) -> None:
    # By its header cell and the unit below it, in round brackets, as the
    # reader names it, so a column given in another unit fails the build; the
    # period and value of a table of period columns, which the reader adds,
    # by their own names, each period's unit checked as its source says
    for name, column in declared_table(asset=asset).columns.items():
        if name in (PERIOD, VALUE):
            assert column.source_name is None, name
            continue
        assert column.source_name is not None, name
        header, opens, unit = column.source_name.rpartition(f" {UNIT_OPENS}")
        assert header, name
        assert opens, name
        assert unit.endswith(UNIT_CLOSES), name


def test_each_productivity_table_by_measure_declares_them_alike() -> None:
    # A copy in each declaration, as a declaration cannot leave its columns to
    # another; so a change to one is made to the others. Each bounds the same
    # two, the employees and the median, as large as its rows are, so its
    # bounds are its own
    first = declared_table(asset=BY_MEASURE[0]).columns
    measures = list(first)[1:]
    for asset in BY_MEASURE:
        columns = declared_table(asset=asset).columns
        assert list(columns)[-len(measures) :] == measures, asset
        for name in measures:
            assert columns[name].model_dump(exclude={"bounds"}) == first[
                name
            ].model_dump(exclude={"bounds"}), (asset, name)
        assert [name for name, each in columns.items() if each.bounds] == BOUNDED, asset


@pytest.mark.parametrize(
    "tables",
    [
        pytest.param(BY_BAND, id="by band"),
        pytest.param(DISTRIBUTIONS, id="distributions"),
    ],
)
def test_each_pair_headed_alike_declares_its_columns_alike(tables: list[str]) -> None:
    # Each table of a pair, as of employees at current and at constant
    # prices, reads the same columns alike but for its bounds, in the unit
    # the other does, from a sheet it knows by its own title
    first = declared_table(asset=tables[0]).columns
    titles = set()
    for asset in tables:
        source = declared_source(asset=asset)
        columns = declared_table(asset=asset).columns
        assert list(columns) == list(first), asset
        for name, column in columns.items():
            assert column.model_dump(exclude={"bounds"}) == first[name].model_dump(
                exclude={"bounds"}
            ), (asset, name)
        assert source.params.get(PERIOD_UNIT) == (
            declared_source(asset=tables[0]).params.get(PERIOD_UNIT)
        )
        title = layout_of(source=source).title
        assert title is not None
        assert title.startswith(f"{_sheet_read(asset=asset)}: "), asset
        titles.add(title)
    assert len(titles) == len(tables)


def test_each_survival_table_reads_its_cohorts_alike() -> None:
    # A cohort a column, each in the unit its units cell gives, (%), though
    # each share is written as a fraction, read as the value is
    first = declared_table(asset=SURVIVAL[0]).columns
    for asset in SURVIVAL:
        columns = declared_table(asset=asset).columns
        assert declared_source(asset=asset).params[PERIOD_UNIT] == "%", asset
        assert columns[PERIOD] == first[PERIOD], asset
        assert columns[VALUE] == first[VALUE], asset


def test_a_cohort_headed_with_a_mark_over_its_unit_is_the_cohort(
    tmp_path: Path,
) -> None:
    # 2021 [p] over (%) reads 2021 (%) [p], its unit before its notes, so it
    # builds as the cohort 2021 in the unit its source says, its mark left out
    # as its table keeps none, to the same content
    raw = fixtures(asset=BY_COHORT)[KEY]
    changed = tmp_path / raw.name
    shutil.copytree(raw, changed)
    sheet = changed / f"xl/worksheets/sheet{len(LAYOUTS[BY_COHORT].first) + 1}.xml"
    strings = changed / "xl/sharedStrings.xml"
    text = sheet.read_text(encoding="utf-8")
    shared = strings.read_text(encoding="utf-8")
    assert LAST_COHORT in text
    marked = LAST_COHORT.replace("<c ", '<c t="s" ', 1).replace(
        "2021", str(shared.count("<si>")), 1
    )
    sheet.write_text(text.replace(LAST_COHORT, marked, 1), encoding="utf-8")
    strings.write_text(
        shared.replace("</sst>", f"<si><t>{MARKED_COHORT}</t></si>\n</sst>", 1),
        encoding="utf-8",
    )

    content = build(asset=BY_COHORT, key=KEY, raw=changed, location=tmp_path / "store")

    assert content == read_golden(asset=BY_COHORT).content[KEY]


def _as_xls(*, raw: Path) -> bytes:
    # A fixture's workbook written as XLS, as the ONS publishes the labour
    # market tables, by the tests' own writer: each sheet's cells as its parts
    # give them, a shared string as its text and any other as its number
    def parsed(part: str) -> ET.Element:
        return ET.parse(raw / part).getroot()  # noqa: S314 - the repo's own fixture

    strings = ["".join(each.itertext()) for each in parsed("xl/sharedStrings.xml")]
    names = [
        sheet.get("name")
        for sheet in parsed("xl/workbook.xml").iter(f"{{{MAIN}}}sheet")
    ]
    sheets = []
    for number, name in enumerate(names, start=1):
        cells: dict[str, Value] = {}
        for cell in parsed(f"xl/worksheets/sheet{number}.xml").iter(CELL):
            held = cell.findtext(HELD)
            assert held is not None
            text = cell.get("t") == TEXT
            cells[str(cell.get("r"))] = strings[int(held)] if text else float(held)
        sheets.append(Sheet(name=str(name), cells=cells))
    return xls(sheets=sheets)


@pytest.mark.parametrize("asset", LABOUR_MARKET)
def test_each_labour_market_fixture_written_as_xls_builds_as_it_does(
    asset: str, tmp_path: Path
) -> None:
    # Its fixture is XLSX parts, read and reviewed as text, as every ONS
    # fixture is; written as the XLS its source publishes, it builds to its
    # golden content, as a cell of either reads alike
    path = tmp_path / "all.xls"
    path.write_bytes(_as_xls(raw=fixtures(asset=asset)[KEY]))

    content = build(asset=asset, key=KEY, raw=path, location=tmp_path / "store")

    assert open_workbook(data=path.read_bytes()).format == WorkbookFormat.XLS
    assert content == read_golden(asset=asset).content[KEY]


@pytest.mark.parametrize("tables", WORKBOOKS.values())
def test_the_tables_of_a_labour_market_workbook_are_one_fixture(
    tables: tuple[str, ...],
) -> None:
    # A copy in each example, as each reads a sheet of one workbook
    first = fixtures(asset=tables[0])[KEY]
    parts = sorted(
        path.relative_to(first) for path in first.rglob("*") if path.is_file()
    )
    for asset in tables[1:]:
        raw = fixtures(asset=asset)[KEY]
        assert (
            sorted(path.relative_to(raw) for path in raw.rglob("*") if path.is_file())
            == parts
        )
        for part in parts:
            assert (raw / part).read_bytes() == (first / part).read_bytes(), (
                asset,
                part,
            )


@pytest.mark.parametrize(("workbook", "tables"), WORKBOOKS.items())
def test_the_tables_of_a_labour_market_workbook_are_declared_alike_but_their_sheets(
    workbook: str, tables: tuple[str, ...]
) -> None:
    # A copy in each declaration, as a declaration cannot leave its columns to
    # another; so a change to one is made to the others: each reads its own
    # sheet, its own series by their identifiers, in bounds of its own, and
    # JOBS02's each its own title and first quarter
    sources = [declared_source(asset=asset) for asset in tables]
    columns = [declared_table(asset=asset).columns for asset in tables]
    first = sources[0].model_dump(exclude={"params"})
    own = dict.fromkeys(OWN_PARAMS.get(workbook, SHEET_ALONE))
    params = {**sources[0].params, **own}

    for source, declared in zip(sources, columns, strict=True):
        assert source.model_dump(exclude={"params"}) == first
        assert source.params.keys() == sources[0].params.keys()
        assert {**source.params, **own} == params
        assert list(declared) == list(columns[0])
        for name, column in declared.items():
            assert column.model_dump(exclude={"source_name", "bounds"}) == columns[0][
                name
            ].model_dump(exclude={"source_name", "bounds"}), name
            assert bool(column.bounds) == bool(columns[0][name].bounds), name


@pytest.mark.parametrize(
    "tables",
    [tables for tables in WORKBOOKS.values() if set(tables) <= set(SURVEYED)],
)
def test_each_sheet_of_a_labour_force_survey_workbook_reads_series_of_its_own(
    tables: tuple[str, ...],
) -> None:
    # Every series but the column of periods its own sheet's, by its CDID, as
    # each sheet is of people, men or women
    named = [
        column.source_name
        for asset in tables
        for name, column in declared_table(asset=asset).columns.items()
        if name != PERIOD_COLUMN
    ]
    assert len(set(named)) == len(named)


def test_each_sheet_of_workforce_jobs_by_industry_reads_its_sections_alike() -> None:
    # By the code of each section, as each sheet heads them, and each sheet
    # its own jobs, told by its title, whether seasonally adjusted or not
    tables = WORKBOOKS["jobs02"]
    columns = [declared_table(asset=asset).columns for asset in tables]
    titles = [declared_source(asset=asset).params[TITLE] for asset in tables]

    for declared in columns:
        assert {name: column.source_name for name, column in declared.items()} == {
            name: column.source_name for name, column in columns[0].items()
        }
    assert len(set(titles)) == len(titles)


@pytest.mark.parametrize("asset", SURVEYED)
def test_a_notes_number_after_a_periods_year_is_built_without_it(
    asset: str, tmp_path: Path
) -> None:
    # Each fixture gives a note's number run on after one period's year, as
    # the real sheets do, built as that period, every other as the sheet
    # writes it
    source = declared_source(asset=asset)
    column = rolling_periods_of(source=source)
    assert column == PERIOD_COLUMN
    header = declared_table(asset=asset).columns[column].source_name
    assert header is not None
    read = read_sheet_table(
        path=served(raw=fixtures(asset=asset)[KEY], into=tmp_path),
        layout=layout_of(source=source),
    ).collect()[header]
    built = collected(asset=asset, key=KEY, raw=fixtures(asset=asset)[KEY])[column]

    noted = [text for text in read if len(text.partition(" ")[2]) > YEAR_DIGITS]
    assert len(noted) == 1
    assert built.to_list() == [
        text.partition(" ")[0] + " " + text.partition(" ")[2][:YEAR_DIGITS]
        for text in read
    ]
    assert built.to_list() != read.to_list()


def _quarter_cells(*, asset: str, tmp_path: Path) -> list[str]:
    # A fixture's column of quarters as its sheet writes each
    source = declared_source(asset=asset)
    quarters = quarter_cells_of(source=source)
    assert quarters is not None
    assert quarters.column == QUARTER_COLUMN
    header = declared_table(asset=asset).read_names()[QUARTER_COLUMN][0]
    layout = layout_of(source=source)
    read = read_table_past_blanks(
        path=served(raw=fixtures(asset=asset)[KEY], into=tmp_path),
        layout=layout,
        blanks=header_blanks_of(source=source, header=layout.header),
    ).collect()
    return read[header].to_list()


@pytest.mark.parametrize("asset", WORKFORCE_JOBS)
def test_a_quarter_is_built_as_its_last_month_less_its_notes_number(
    asset: str, tmp_path: Path
) -> None:
    # Each fixture gives a note's number after one quarter or two, run on
    # after its year or after its mark, as the real sheets do, each built as
    # that quarter, its year in full from the first the source gives, a
    # quarter on from the one above it
    cells = _quarter_cells(asset=asset, tmp_path=tmp_path)
    built = collected(asset=asset, key=KEY, raw=fixtures(asset=asset)[KEY])
    first = quarter_cells_of(source=declared_source(asset=asset))
    assert first is not None

    quarters = built[QUARTER_COLUMN].to_list()
    assert [f"{each:%b %y}" for each in quarters] == [
        cell[:QUARTER_WRITTEN] for cell in cells
    ]
    assert quarters[0].year == first.first_year
    assert [
        (later.year - earlier.year) * 12 + later.month - earlier.month
        for earlier, later in itertools.pairwise(quarters)
    ] == [3] * (len(quarters) - 1)
    noted = [
        cell
        for cell in cells
        if cell.partition(" (")[0][QUARTER_WRITTEN:] or cell.partition(") ")[2]
    ]
    assert noted


@pytest.mark.parametrize("asset", WORKFORCE_JOBS)
def test_a_quarter_marked_revised_or_provisional_keeps_its_mark(
    asset: str, tmp_path: Path
) -> None:
    # True in the mark's column for every quarter whose cell gives it in round
    # brackets, and false for every other, each fixture giving both, though
    # the real sheet of self-employment jobs not seasonally adjusted marks no
    # quarter revised, and its newest quarter provisional, as every real
    # sheet's is
    cells = _quarter_cells(asset=asset, tmp_path=tmp_path)
    built = collected(asset=asset, key=KEY, raw=fixtures(asset=asset)[KEY])

    for mark, column in (("(r)", "marked_revised"), ("(p)", "marked_provisional")):
        assert built[column].to_list() == [mark in cell for cell in cells], mark
    assert built["marked_revised"].any()
    assert built["marked_provisional"].to_list()[-1]

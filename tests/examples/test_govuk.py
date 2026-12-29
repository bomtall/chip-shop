import csv
import io
import shutil
from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import DType
from fryer.core.fetch_pattern import FetchPattern
from fryer.core.sheet_layout import HEADER, SHEET, cell_at
from fryer.core.workbook import WorkbookFormat, open_workbook
from fryer.fetch.http_file import MEDIA_TYPE
from tests.core.workbooks import ODS_MIMETYPE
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
    from pathlib import Path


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


def test_the_fifteen_workbooks_a_govuk_page_attaches() -> None:
    assert WORKBOOKS == [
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
        "home_office.actions_against_sponsors",
        "home_office.asylum_claims_by_prior_route",
        "home_office.asylum_initial_decisions",
        "home_office.citizenship_grants",
        "home_office.sponsor_licence_applications",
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


# The tables of a quarter a row, which keep it as Q1 to Q4 however each writes it
QUARTERLY = [asset for asset in WORKBOOKS if asset.endswith("_quarterly")]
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
# The workbooks served as ODS, each fixture an ODS file's parts, and the rest,
# each an XLSX file's
ODS_WORKBOOKS = [
    asset
    for asset in WORKBOOKS
    if declared_source(asset=asset).params[MEDIA_TYPE] == ODS_MIMETYPE
]
XLSX_WORKBOOKS = [asset for asset in WORKBOOKS if asset not in ODS_WORKBOOKS]
# The table's sheet in each XLSX fixture, after its contents sheet, and the
# part of each ODS fixture that holds every sheet's cells, a number's value
# among a cell's attributes
TABLE_SHEET = "xl/worksheets/sheet2.xml"
ODS_CONTENT = "content.xml"
ODS_VALUE = 'office:value="'
# The Home Office's tables, each keyed by its quarter first, and those of them
# by nationality, the detailed datasets a pivot table reads
HOME_OFFICE = [asset for asset in WORKBOOKS if asset.startswith("home_office.")]
BY_NATIONALITY = [
    asset
    for asset in HOME_OFFICE
    if "nationality" in declared_table(asset=asset).columns
]
# The nationality and region of the claims by prior route before 2020, which
# are not counted by nationality, as no other table is
CLAIMS_BY_PRIOR_ROUTE = "home_office.asylum_claims_by_prior_route"
NOT_BY_NATIONALITY = "Total (pre-2020)"


@pytest.mark.parametrize("asset", WORKBOOKS)
def test_each_workbook_fixture_is_of_the_type_it_is_served_as(
    tmp_path: Path, asset: str
) -> None:
    raw = served(raw=fixtures(asset=asset)[KEY], into=tmp_path)

    form = open_workbook(data=raw.read_bytes()).format

    assert (form == WorkbookFormat.ODS) == (asset in ODS_WORKBOOKS)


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


@pytest.mark.parametrize("asset", XLSX_WORKBOOKS)
def test_a_change_to_one_value_of_a_workbook_changes_the_hash(
    tmp_path: Path, asset: str
) -> None:
    raw = fixtures(asset=asset)["all"]
    changed = tmp_path / raw.name
    shutil.copytree(raw, changed)
    sheet = changed / TABLE_SHEET
    header = cell_at(reference=str(declared_source(asset=asset).params[HEADER]))
    text = sheet.read_text(encoding="utf-8")
    # The last number of the table's first row, one row to a line
    row = text.index(f'<row r="{header.row + 1}">')
    value = text.rindex("<v>", row, text.index("</row>", row)) + len("<v>")
    end = text.index("</v>", value)
    number = text[value:end]
    sheet.write_text(
        text[:value] + str(float(number) + 1) + text[end:], encoding="utf-8"
    )

    content = build(asset=asset, key=KEY, raw=changed, location=tmp_path / "store")

    assert content != read_golden(asset=asset).content[KEY]


@pytest.mark.parametrize("asset", ODS_WORKBOOKS)
def test_a_change_to_one_value_of_an_ods_workbook_changes_the_hash(
    tmp_path: Path, asset: str
) -> None:
    raw = fixtures(asset=asset)[KEY]
    changed = tmp_path / raw.name
    shutil.copytree(raw, changed)
    part = changed / ODS_CONTENT
    sheet = declared_source(asset=asset).params[SHEET]
    first = next(iter(declared_table(asset=asset).source_names().values()))
    text = part.read_text(encoding="utf-8")
    # The last number of the table's first row, one row to a line: the row
    # after its header's, which its first column's name starts
    table = text.index(f'table:name="{sheet}"')
    header = text.index(f"<text:p>{first}</text:p>", table)
    row = text.index("<table:table-row>", header)
    end_of_row = text.index("</table:table-row>", row)
    value = text.rindex(ODS_VALUE, row, end_of_row) + len(ODS_VALUE)
    end = text.index('"', value)
    number = text[value:end]
    part.write_text(
        text[:value] + str(float(number) + 1) + text[end:], encoding="utf-8"
    )

    content = build(asset=asset, key=KEY, raw=changed, location=tmp_path / "store")

    assert content != read_golden(asset=asset).content[KEY]

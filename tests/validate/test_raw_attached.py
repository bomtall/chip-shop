import tomllib

import pytest
from pydantic import ValidationError

from fryer.core.declaration import Declaration
from fryer.core.fetch_pattern import FetchPattern
from fryer.core.zip_members import Members
from fryer.run.patterns import PATTERNS
from fryer.validate.raw_attached import RAW_CHECKS, RawValidatorsError, raw_validators
from fryer.validate.raw_checks import (
    RawFieldCount,
    RawNotEmpty,
    RawNotHtml,
    RawSizeChange,
)
from fryer.validate.raw_workbook import RawWorkbook
from fryer.validate.raw_zip import RawZipFieldCount, RawZipMembers
from tests.core.declarations import REGIONS, SHEETS_SPREADSHEET, SPREADSHEET
from tests.examples.golden import declaration

# Judged whatever the source holds; a source that names no shrink may shrink
# by half
EVERY = (RawNotEmpty(), RawSizeChange(max_shrink=0.5))

FETCH = {
    "fetch": "http_file",
    "url": "https://data.example.org/sales-{key}.csv",
    "hosts": ["data.example.org"],
    "terms": "https://data.example.org/terms",
}
SOURCE = {
    "name": "example.sales",
    "description": "Synthetic sales.",
    "licence": "OGL-3.0",
    "attribution": "Synthetic",
    "source": FETCH,
    "keys": {"kind": "range", "step": "year", "start": "2020"},
}
TABLE = {
    "primary_key": ["id"],
    "columns": {"id": {"dtype": "str"}, "price": {"dtype": "i64"}},
}


def test_land_registry_is_judged_as_rows_of_its_sixteen_fields() -> None:
    assert raw_validators(
        declaration=declaration(asset="land_registry.price_paid"), key="2024"
    ) == (
        *EVERY,
        RawNotHtml(),
        RawFieldCount(fields=16),
    )


def test_a_table_the_config_builds_has_its_width_judged() -> None:
    declared = Declaration.model_validate({**SOURCE, "table": TABLE})

    assert raw_validators(declaration=declared, key="2024") == (
        *EVERY,
        RawNotHtml(),
        RawFieldCount(fields=2),
    )


ZIPPED = {
    **FETCH,
    "fetch": "http_zip",
    "url": "https://data.example.org/sales-{key}.zip",
    "params": {"member_prefix": "{key}/", "member_suffix": ".csv"},
}
SALES_2024 = Members(prefix="2024/", suffix=".csv")
# A column its file has from 2022, and one it had until 2021
RANGED = {
    "id": {"dtype": "str"},
    "price": {"dtype": "i64"},
    "code": {"dtype": "str", "first_key": "2022"},
    "old": {"dtype": "str", "last_key": "2021"},
}


@pytest.mark.parametrize("key", ["2021", "2022"])
def test_a_key_is_judged_by_the_width_of_the_columns_its_file_has(key: str) -> None:
    declared = Declaration.model_validate(
        {**SOURCE, "table": {"primary_key": ["id"], "columns": RANGED}}
    )

    assert raw_validators(declaration=declared, key=key) == (
        *EVERY,
        RawNotHtml(),
        RawFieldCount(fields=3),
    )


@pytest.mark.parametrize(("key", "fields"), [("2021", 3), ("2022", 4)])
def test_a_zip_with_no_header_row_is_judged_by_what_its_key_has(
    key: str, fields: int
) -> None:
    columns = {**RANGED, "new": {"dtype": "str", "first_key": "2022"}}
    declared = Declaration.model_validate(
        {
            **SOURCE,
            "source": ZIPPED,
            "table": {"primary_key": ["id"], "columns": columns},
        }
    )
    members = Members(prefix=f"{key}/", suffix=".csv")

    assert raw_validators(declaration=declared, key=key)[-1] == RawZipFieldCount(
        members=members, fields=fields, header=None
    )


def test_police_crime_is_judged_by_the_members_its_month_reads() -> None:
    members = Members(prefix="2024-05/", suffix="-street.csv")

    assert raw_validators(
        declaration=declaration(asset="police.street_crime"), key="2024-05"
    ) == (
        *EVERY,
        RawNotHtml(),
        RawZipMembers(members=members),
        RawZipFieldCount(members=members, fields=None, header=None),
    )


def test_code_point_open_is_judged_by_the_width_its_columns_declare() -> None:
    # Its members of data have no header row, so no row says how wide they are
    members = Members(prefix="Data/CSV/", suffix=".csv")

    assert raw_validators(
        declaration=declaration(asset="os.code_point_open"), key="GB"
    ) == (
        *EVERY,
        RawNotHtml(),
        RawZipMembers(members=members),
        RawZipFieldCount(members=members, fields=10, header=None),
    )


def test_a_zip_of_groups_and_observations_is_judged_as_any_zip_by_its_header() -> None:
    # Its group rows leave fields empty but write every one, so each row is as
    # wide as the header
    members = Members(prefix="WS_EER_csv_flat", suffix=".csv")

    assert raw_validators(
        declaration=declaration(asset="bis.effective_exchange_rates"), key="all"
    ) == (
        *EVERY,
        RawNotHtml(),
        RawZipMembers(members=members),
        RawZipFieldCount(members=members, fields=None, header=None),
    )


def test_a_zip_whose_header_is_read_as_written_is_judged_by_it_and_its_width() -> None:
    members = Members(prefix="WS_NA_SEC_DSS_csv_flat", suffix=".csv")
    declared = declaration(asset="bis.debt_securities_statistics")
    assert declared.table is not None
    names = list(declared.table.source_names().values())

    assert raw_validators(declaration=declared, key="all") == (
        *EVERY,
        RawNotHtml(),
        RawZipMembers(members=members),
        RawZipFieldCount(members=members, fields=51, header=",".join(names)),
    )


def test_a_zip_whose_header_is_read_as_written_kept_whole_is_judged_whole() -> None:
    declared = Declaration.model_validate(
        {**SOURCE, "source": {**ZIPPED, "fetch": "unquoted_header_zip"}}
    )

    assert raw_validators(declaration=declared, key="2024") == (
        *EVERY,
        RawNotHtml(),
        RawZipMembers(members=SALES_2024),
    )


def test_a_zip_no_table_is_read_from_is_judged_whole_but_not_as_csv() -> None:
    declared = Declaration.model_validate({**SOURCE, "source": ZIPPED})

    assert raw_validators(declaration=declared, key="2024") == (
        *EVERY,
        RawNotHtml(),
        RawZipMembers(members=SALES_2024),
    )


def test_pages_of_features_are_judged_as_no_error_page() -> None:
    # The fetch checked each page as JSON as it kept it, so no width is judged
    assert raw_validators(
        declaration=declaration(asset="ons.regions_december_2023"), key="BUC"
    ) == (*EVERY, RawNotHtml())


def test_pages_of_world_bank_records_are_judged_as_no_error_page() -> None:
    # As pages of features are, since the fetch checked each as it kept it
    assert raw_validators(
        declaration=declaration(asset="world_bank.population"), key="SP.POP.TOTL"
    ) == (*EVERY, RawNotHtml())


def test_an_ons_time_series_is_judged_by_the_width_of_its_first_row() -> None:
    # A column per series, as many as the release has, so none is declared
    assert raw_validators(
        declaration=declaration(asset="ons.consumer_price_inflation"), key="mm23"
    ) == (*EVERY, RawNotHtml(), RawFieldCount(fields=None))


def test_an_ons_time_series_no_table_is_read_from_is_judged_by_size_alone() -> None:
    source = {**FETCH, "fetch": "ons_time_series"}
    declared = Declaration.model_validate({**SOURCE, "source": source})

    assert raw_validators(declaration=declared, key="2024") == EVERY


def test_an_answer_of_gho_records_is_judged_as_no_error_page() -> None:
    # As pages of World Bank records are, since the fetch checked it as it kept it
    assert raw_validators(
        declaration=declaration(asset="who.life_expectancy"), key="WHOSIS_000001"
    ) == (*EVERY, RawNotHtml())


def test_a_file_a_govuk_page_attaches_is_judged_as_one_file_of_text() -> None:
    # The file the page attaches, not the page, as http_file's is judged
    assert raw_validators(
        declaration=declaration(asset="desnz.gas_consumption_by_region"), key="all"
    ) == (*EVERY, RawNotHtml(), RawFieldCount(fields=15))


def test_a_govuk_attachment_no_table_is_read_from_is_judged_by_size_alone() -> None:
    source = {**FETCH, "fetch": "govuk_attachment"}
    declared = Declaration.model_validate({**SOURCE, "source": source})

    assert raw_validators(declaration=declared, key="2024") == EVERY


@pytest.mark.parametrize("key", ["2025-Q2", "2025-Q2-revised-2026-02-12"])
def test_a_publication_is_judged_by_the_fields_of_its_file_not_its_key(
    key: str,
) -> None:
    # VTE's eleven, not the quarter and the day revised its build adds
    assert raw_validators(
        declaration=declaration(asset="nhs_england.vte_risk_assessment"), key=key
    ) == (*EVERY, RawNotHtml(), RawFieldCount(fields=11))


@pytest.mark.parametrize("key", ["2019-Q4", "2019-Q1-revised-2021-05-07"])
def test_a_publication_in_sections_is_judged_by_the_width_of_its_first_row(
    key: str,
) -> None:
    # A group of columns a period, as many as the file has, so no count of the
    # declared columns says how wide its rows are
    assert raw_validators(
        declaration=declaration(asset="nhs_england.vte_risk_assessment_before_2020"),
        key=key,
    ) == (*EVERY, RawNotHtml(), RawFieldCount(fields=None))


def test_a_publication_in_sections_on_a_sheet_is_judged_as_holding_the_sheet() -> None:
    # A workbook, so an error page, another kind of file or a workbook without
    # the sheet would not build
    assert raw_validators(
        declaration=declaration(asset="nhs_england.vte_risk_assessment_before_2012"),
        key="2011-Q3",
    ) == (
        *EVERY,
        RawNotHtml(),
        RawWorkbook(sheet="Q2 2011-12 VTE Risk Assessments"),
    )


@pytest.mark.parametrize(
    ("key", "sheet"),
    [
        ("2010-Q3", "Q2 2010-11 VTE risk assessments"),
        ("2011-Q1-revised-2011-07-01", "Q4 2010-11 VTE risk assessments"),
    ],
    ids=["a quarter's first file", "a revision in the next calendar year"],
)
def test_a_publication_on_a_sheet_named_by_its_quarter_is_judged_by_its_keys(
    key: str, sheet: str
) -> None:
    # As each of 2010-11's workbooks names its sheet by its quarter
    assert raw_validators(
        declaration=declaration(asset="nhs_england.vte_risk_assessment_before_2011"),
        key=key,
    ) == (*EVERY, RawNotHtml(), RawWorkbook(sheet=sheet))


def test_a_publication_no_table_is_read_from_is_judged_by_size_alone() -> None:
    source = {**FETCH, "fetch": "http_publications"}
    declared = Declaration.model_validate({**SOURCE, "source": source})

    assert raw_validators(declaration=declared, key="2024") == EVERY


def test_pages_of_ukhsa_records_are_judged_as_no_error_page() -> None:
    # As pages of features are, since the fetch checked each as it kept it, and
    # the build checks them again as it reads them
    assert raw_validators(
        declaration=declaration(asset="ukhsa.flu_test_positivity_weekly"),
        key="influenza_testing_positivityByWeek",
    ) == (*EVERY, RawNotHtml())


def test_a_table_from_a_pattern_the_runner_has_not_got_is_judged_by_size_alone() -> (
    None
):
    source = {**FETCH, "fetch": "feed"}
    declared = Declaration.model_validate({**SOURCE, "source": source, "table": TABLE})

    assert raw_validators(declaration=declared, key="2024") == EVERY


def test_a_workbook_the_config_builds_is_judged_as_holding_its_sheet() -> None:
    declared = Declaration.model_validate(tomllib.loads(SPREADSHEET))

    assert raw_validators(declaration=declared, key="all") == (
        *EVERY,
        RawNotHtml(),
        RawWorkbook(sheet="Table_1"),
    )


def test_a_workbook_read_across_sheets_is_judged_as_holding_each() -> None:
    declared = Declaration.model_validate(tomllib.loads(SHEETS_SPREADSHEET))

    assert raw_validators(declaration=declared, key="all") == (
        *EVERY,
        RawNotHtml(),
        *(RawWorkbook(sheet=sheet) for sheet in REGIONS),
    )


def test_a_workbook_no_table_is_read_from_is_judged_by_size_alone() -> None:
    data = tomllib.loads(SPREADSHEET)
    del data["table"]
    declared = Declaration.model_validate(data)

    assert raw_validators(declaration=declared, key="all") == EVERY


def test_a_workbook_an_ons_page_links_to_is_judged_as_holding_its_sheet() -> None:
    # The workbook the page links to, not the page, as http_spreadsheet's is
    assert raw_validators(
        declaration=declaration(asset="ons.uk_flights"), key="all"
    ) == (*EVERY, RawNotHtml(), RawWorkbook(sheet="1.Daily Flights"))


def test_an_ons_dataset_no_table_is_read_from_is_judged_by_size_alone() -> None:
    source = {**FETCH, "fetch": "ons_dataset"}
    declared = Declaration.model_validate({**SOURCE, "source": source})

    assert raw_validators(declaration=declared, key="2024") == EVERY


def test_a_workbook_a_govuk_page_attaches_is_judged_as_holding_its_sheet() -> None:
    # The workbook the page attaches, not the page, as http_spreadsheet's is
    # judged
    assert raw_validators(
        declaration=declaration(asset="desnz.petroleum_product_prices_monthly"),
        key="all",
    ) == (*EVERY, RawNotHtml(), RawWorkbook(sheet="4.1.1"))


def test_a_govuk_spreadsheet_no_table_is_read_from_is_judged_by_size_alone() -> None:
    source = {**FETCH, "fetch": "govuk_spreadsheet"}
    declared = Declaration.model_validate({**SOURCE, "source": source})

    assert raw_validators(declaration=declared, key="2024") == EVERY


def test_bytes_no_table_is_read_from_are_judged_by_size_alone() -> None:
    declared = Declaration.model_validate(SOURCE)

    assert raw_validators(declaration=declared, key="2024") == EVERY


def test_a_file_a_build_of_its_own_reads_is_judged_by_size_alone() -> None:
    # The build reads the file as it likes, so no shape is declared for it
    declared = Declaration.model_validate(
        {**SOURCE, "table": TABLE, "build": "fryer.example.sales:parse"}
    )

    assert raw_validators(declaration=declared, key="2024") == EVERY


def test_a_source_sets_how_far_its_file_may_shrink() -> None:
    source = {**FETCH, "max_shrink": 0.2}
    declared = Declaration.model_validate({**SOURCE, "source": source})

    assert raw_validators(declaration=declared, key="2024") == (
        RawNotEmpty(),
        RawSizeChange(max_shrink=0.2),
    )


@pytest.mark.parametrize("max_shrink", [0, 1, -0.1, 1.5])
def test_a_shrink_is_a_share_above_none_and_below_all(max_shrink: float) -> None:
    # None would hold every smaller file, and all would hold none
    source = {**FETCH, "max_shrink": max_shrink}

    with pytest.raises(ValidationError) as raised:
        Declaration.model_validate({**SOURCE, "source": source})

    assert "source.max_shrink" in str(raised.value)


def test_an_asset_that_fetches_nothing_has_no_raw_file() -> None:
    declared = Declaration.model_validate(
        {
            **{
                name: SOURCE[name] for name in ("description", "licence", "attribution")
            },
            "name": "derived.sales_by_area",
            "reads": {"example.sales": "same"},
            "build": "fryer.derive.sales:by_area",
            "table": TABLE,
        }
    )

    with pytest.raises(RawValidatorsError) as raised:
        raw_validators(declaration=declared, key="2024")

    assert "derived.sales_by_area fetches nothing" in str(raised.value)


def test_every_pattern_the_runner_has_is_judged_as_it_is_read() -> None:
    # Not by size alone, as a pattern the runner has not got is
    assert set(RAW_CHECKS) == set(FetchPattern) == set(PATTERNS)

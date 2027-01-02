import json
from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.clean.error import CleanError
from fryer.clean.sheet_table import read_sheet
from fryer.core.capped_figures import CAP_MARK, capped_figures_of, capped_flag
from fryer.core.clock import FrozenClock
from fryer.core.declaration import (
    RAW_PREFIX,
    REPEAT,
    DiscoveredKeys,
    DType,
    ListedKeys,
    NewestKeys,
    PageListing,
)
from fryer.core.graph import load_graph
from fryer.core.keys import ALL_KEY, expected_keys
from fryer.core.period import MONTHS, QUARTERS, Step, key_of, period_on
from fryer.core.publications import file_fields, publication_of
from fryer.core.sheet_layout import Cell, column_letters, layout_of, one_line
from fryer.core.wordpress_fields import lists_parents
from fryer.core.workbook import WorkbookFormat, open_workbook
from fryer.fetch.errors import FetchError
from fryer.fetch.http_file import media_types_of
from fryer.fetch.wordpress_pages import children_asked, pages_asked
from fryer.run.code import derived_build
from tests.clean.sheet_tables import read_sheet_table
from tests.core.workbooks import Sheet, xls
from tests.examples.derived_checks import derived_checks, derived_subject
from tests.examples.golden import (
    AFTER_EVERY_KEY,
    DATASETS,
    EXAMPLES,
    LISTING,
    RAW,
    collected,
    declaration,
    declared_source,
    declared_table,
    derived_inputs,
    derived_keys,
    every_key,
    fixtures,
    listing_offered,
    offered,
)
from tests.examples.zipped import served

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import Key

AE = "nhs_england.ae_attendances_and_emergency_admissions"
CANCELLED = "nhs_england.cancelled_elective_operations"
ASSETS = [AE, CANCELLED]
# No ODS code starts with a digit, and no organisation's name with FIXTURE, so
# no fixture row can be a real provider's; England's row is TOTAL throughout
FAKE_CODE = "0"
FAKE_NAME = "FIXTURE"
ENGLAND = "TOTAL"
UPLOADS = "https://www.england.nhs.uk/statistics/wp-content/uploads/sites/2"
NOVEMBER = f"{UPLOADS}/2026/12/November-2026-CSV-fixture.csv"
INCOMPLETE = "nhs_england.rtt_incomplete_pathways"
ADMITTED = "nhs_england.rtt_admitted_pathways"
NON_ADMITTED = "nhs_england.rtt_non_admitted_pathways"
NEW_PERIODS = "nhs_england.rtt_new_periods"
# The referral to treatment measures, each by how its file's name starts
RTT = {
    INCOMPLETE: "Incomplete-Provider",
    ADMITTED: "Admitted-Provider",
    NON_ADMITTED: "NonAdmitted-Provider",
    NEW_PERIODS: "New-Periods-Provider",
}
# The types a workbook is served as, XLSX's and XLS's
XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
XLS = "application/vnd.ms-excel"
# Months of the incomplete pathways fixture before and after March 2025,
# when the share waiting over 52 weeks was added, and its first month, an XLS
# workbook, before October 2022 added the total waiting over 65 weeks
BEFORE, AFTER = "2025-02", "2026-10"
FIRST_XLS = "2022-09"
OVER_65_WEEKS = "Total 65 plus weeks"
PROVIDERS = "nhs_england.virtual_wards_by_provider"
VIRTUAL_WARDS = [PROVIDERS, "nhs_england.virtual_wards_by_icb"]
WORKBOOKS = [*RTT, *VIRTUAL_WARDS]
# England's row of the virtual ward workbooks, its region and codes -, and
# of the vaccinations', its code and its name, as their sources write them
ENGLANDS = {"-", "ENGLAND*", "England", "X24", "England3"}
# The tables whose totals a blank row parts from their rows, each read from
# the row below them that its source names
SITES = "nhs_england.mixed_sex_accommodation_breaches_by_site"
IMAGING = "nhs_england.diagnostic_imaging_by_provider"
CENTRES = "nhs_england.community_diagnostic_centre_activity"
BELOW_TOTALS = [SITES, IMAGING, CENTRES]
# How their total rows name what they total
TOTALS = {"England", "ENGLAND", "Total"}
# Read by the names of financial years: community health services' months and
# VTE risk assessment's quarters, the second on its year pages' children
WAITING_LISTS = "nhs_england.community_health_services_waiting_lists"
VTE = "nhs_england.vte_risk_assessment"
# Each of its quarters as NHS England published it last
VTE_LATEST = "derived.vte_risk_assessment_latest"
# Its quarters published as XLS workbooks alone, linked from one page: those
# of 2010-11, and 2011-12's second, each laid out otherwise
BEFORE_2011 = "nhs_england.vte_risk_assessment_before_2011"
BEFORE_2011_LATEST = "derived.vte_risk_assessment_before_2011_latest"
BEFORE_2012 = "nhs_england.vte_risk_assessment_before_2012"
BEFORE_2012_LATEST = "derived.vte_risk_assessment_before_2012_latest"
# 2024-25's files, each in the layout of the day it was published: those of
# January 2025 give no ICB, operator or standard, call an NHS trust an acute
# trust and give the region before the provider's name; those of March to
# June 2025 give no standard
JANUARY_2025 = ["2024-Q2", "2024-Q3"]
SPRING_2025 = [
    "2024-Q2-revised-2025-04-10",
    "2024-Q3-revised-2025-04-10",
    "2024-Q4",
    "2024-Q4-revised-2025-04-10",
    "2025-Q1",
]
# The series published whole, each upload at a new url, each one key at the
# newest file its work area's page links to
SYSTEM = "nhs_england.ambulance_system_indicators"
OUTCOMES = "nhs_england.ambulance_clinical_outcomes"
CONTINUING = "nhs_england.continuing_healthcare"
FOLLOW_UP = "nhs_england.patient_initiated_follow_up"
DASHBOARD = "nhs_england.rtt_dashboard_by_provider"
# Specialist advice, by the provider responding and by the ICB the requests
# were raised in, from one page, each giving a key on two rows
ADVICE_BY_PROVIDER = "nhs_england.specialist_advice_by_provider"
ADVICE_BY_ICB = "nhs_england.specialist_advice_by_icb"
ADVICE = [ADVICE_BY_PROVIDER, ADVICE_BY_ICB]
# And the workbooks so published: the series of mixed-sex accommodation's
# breaches each month and of intermediate care each day, and the season of
# each vaccination to date, a file a week
TIME_SERIES = "nhs_england.mixed_sex_accommodation_time_series"
INTERMEDIATE = "nhs_england.intermediate_care_daily_series"
FLU = "nhs_england.flu_vaccinations_by_icb"
COVID_19 = "nhs_england.covid_19_vaccinations_by_icb"
RSV = "nhs_england.rsv_vaccinations_by_icb"
VACCINATIONS = [FLU, COVID_19, RSV]
# Each series' file as its example's listing links to it, the files of text
NEWEST_TEXT = {
    SYSTEM: f"{UPLOADS}/2026/12/AmbSYS-to-Nov-2026-fixture.csv",
    OUTCOMES: f"{UPLOADS}/2026/12/AmbCO-until-2026-July-fixture.csv",
    CONTINUING: (
        f"{UPLOADS}/2026/11/CHC-and-FNC-Data-File-Q1-2017-18-to-Q2-2026-27-fixture.csv"
    ),
    FOLLOW_UP: (
        f"{UPLOADS}/2026/12/PIFU-Activity-by-month-and-provider-data-extract-fixture.csv"
    ),
    DASHBOARD: f"{UPLOADS}/2026/12/20261110_Apr23_to_Oct26_input_provider-fixture.csv",
    ADVICE_BY_PROVIDER: (
        f"{UPLOADS}/2026/12/"
        "Provider-specialist-advice-activity-full-dataset-from-April-2022-fixture.csv"
    ),
    ADVICE_BY_ICB: (
        f"{UPLOADS}/2026/12/"
        "ICB-specialist-advice-activity-full-dataset-from-April-2022-fixture.csv"
    ),
}
# And the workbooks
NEWEST_WORKBOOKS = {
    TIME_SERIES: f"{UPLOADS}/2026/12/MSA-Time-Series-October-2026-fixture.xlsx",
    INTERMEDIATE: (
        f"{UPLOADS}/2026/12/"
        "Intermediate-care-timeseries-data-October-2022-November-2026-fixture.xlsx"
    ),
    FLU: f"{UPLOADS}/2026/12/Flu-vaccinations-24-December-2026-fixture.xlsx",
    COVID_19: (
        f"{UPLOADS}/2026/12/COVID-19-weekly-vaccinations-24-December-2026-fixture.xlsx"
    ),
    RSV: f"{UPLOADS}/2026/12/RSV-vaccinations-24-December-2026-fixture.xlsx",
}
NEWEST = {**NEWEST_TEXT, **NEWEST_WORKBOOKS}
SERIES = list(NEWEST)
# The series whose names say no period, so a second file so named is refused
UNDATED_WORKBOOKS = [TIME_SERIES, INTERMEDIATE]
UNDATED = [CONTINUING, FOLLOW_UP, DASHBOARD, *ADVICE, *UNDATED_WORKBOOKS]
# The flu vaccinations' file of the week before, linked below the newest, and
# the newest file on the archive of the seasons before
FLU_WEEK_BEFORE = f"{UPLOADS}/2026/12/Flu-vaccinations-17-December-2026-1-fixture.xlsx"
FLU_ARCHIVED = f"{UPLOADS}/2026/04/Flu-vaccinations-16-April-2026-fixture.xlsx"
# A file of the 2022-23 season that the flu work area's page links to
FLU_OF_2022 = f"{UPLOADS}/2022/11/Flu-vaccinations-03-November-2022-fixture.xlsx"
# England's codes and name in the series, as each source writes them
ENGLAND_IN_SERIES = {"Eng", "E1", "England"}
# The columns of the series that name an organisation, by its code or its
# name; a region's row of the ambulance series names its region by name where
# a service's row gives its region's code
NAMING = {
    SYSTEM: ["region", "org_code", "org_name"],
    OUTCOMES: ["region", "org_code", "org_name"],
    CONTINUING: ["organisation_code", "organisation_name"],
    FOLLOW_UP: ["provider_code", "provider_name", "region_name", "region_code"],
    DASHBOARD: ["provider_code"],
    ADVICE_BY_PROVIDER: ["provider_code", "provider_name"],
    ADVICE_BY_ICB: ["icb_code", "icb_name"],
}
# The sources of CSV files, each by how its files end a line
LINE_ENDINGS = {
    AE: "\r\n",
    CANCELLED: "\r\n",
    VTE: "\n",
    **dict.fromkeys(NEWEST_TEXT, "\r\n"),
}
# The files whose header orders their columns otherwise than the declaration:
# VTE's of January 2025, which give the region before the provider's name
HEADED_OTHERWISE = dict.fromkeys(
    ((VTE, key) for key in JANUARY_2025),
    (
        "org_code",
        "region",
        "org_name",
        "org_type",
        "number_of_vte_assessed_admissions",
        "total_admissions",
        "percentage_of_admitted_patients_risk_assessed_for_vte",
        "date",
    ),
)
# Before the dashboard's header, as its source writes one, which the build drops
BOM = "\ufeff"
# What each source writes before its header, where it writes anything
BEFORE_HEADER = {DASHBOARD: BOM}


def _listing(*, asset: str) -> str:
    return (EXAMPLES / asset / LISTING).read_text(encoding="utf-8")


def _offers(*, asset: str, text: str) -> dict[Key, str]:
    declared = declaration(asset=asset)
    assert declared.source is not None
    assert isinstance(declared.keys, ListedKeys)
    return listing_offered(text=text, source=declared.source, keys=declared.keys)


@dataclass(frozen=True, kw_only=True)
class _Month:
    year: int
    month: int

    def period(self) -> int:
        return period_on(step=Step.MONTH, day=date(self.year, self.month, 1))


def _months(*, first: _Month, last: _Month) -> set[str]:
    periods = range(first.period(), last.period() + 1)
    return {key_of(step=Step.MONTH, period=period) for period in periods}


@pytest.mark.parametrize("asset", ASSETS)
def test_the_fixture_has_no_real_rows(asset: str) -> None:
    built = every_key(asset=asset)
    names = [name for name in built.columns if name.endswith("org_name")]

    assert all(
        code == ENGLAND or code.startswith(FAKE_CODE) for code in built["org_code"]
    )
    for name in names:
        assert all(each == ENGLAND or FAKE_NAME in each for each in built[name])


@pytest.mark.parametrize(
    ("asset", "ending"), LINE_ENDINGS.items(), ids=list(LINE_ENDINGS)
)
def test_the_fixture_is_headed_as_the_source_is(asset: str, ending: str) -> None:
    # By the columns its file has, not those a build adds from its key, in
    # the declared order, but where its source orders them otherwise
    table = declared_table(asset=asset)
    for key, raw in fixtures(asset=asset).items():
        text = raw.read_bytes().decode("utf-8")
        header = text.removeprefix(BEFORE_HEADER.get(asset, "")).partition(ending)[0]
        fields = file_fields(table=table, key=key)
        names = header.replace('"', "").split(",")
        assert names == list(HEADED_OTHERWISE.get((asset, key), fields))
        assert sorted(names) == sorted(fields)


def test_each_month_of_ae_holds_one_row_a_provider_and_englands() -> None:
    for key, raw in fixtures(asset=AE).items():
        month = collected(asset=AE, key=key, raw=raw)
        totals = month.filter(month["org_code"] == ENGLAND)

        assert totals["period"].to_list() == [ENGLAND]
        assert set(month["period"]) - {ENGLAND} == {
            f"MSitAE-{'OCTOBER' if key.endswith('10') else 'NOVEMBER'}-2026"
        }


def test_each_year_of_cancelled_operations_is_the_financial_year_it_starts() -> None:
    for key, raw in fixtures(asset=CANCELLED).items():
        year = collected(asset=CANCELLED, key=key, raw=raw)
        later = f"{(int(key) + 1) % 100:02d}"

        assert set(year["year"]) <= {f"{key}-{later}", f"{key} - {later}"}


def test_the_ae_listing_offers_every_month_from_its_start() -> None:
    # Not the months before October 2024, the spreadsheets of the same months,
    # the commentaries or the weekly files of another year
    assert offered()[f"{RAW_PREFIX}{AE}"] == _months(
        first=_Month(year=2024, month=10), last=_Month(year=2026, month=11)
    )


def test_the_cancelled_operations_listing_offers_each_year_from_its_start() -> None:
    # 2023-24's link goes to a spreadsheet, and the quarters' files are named
    # otherwise
    assert offered()[f"{RAW_PREFIX}{CANCELLED}"] == {"2024", "2025", "2026"}


def test_a_new_month_on_the_page_is_a_new_key_without_a_code_change() -> None:
    graph = load_graph(directory=DATASETS)
    text = _listing(asset=AE)
    link = f'<li><a href=\\"{NOVEMBER}\\">Monthly A&amp;E November 2026 (CSV, 28KB)</a>'
    assert link in text
    # As the 2026-27 page changes each month, when a month's data is added
    december = link.replace("November", "December").replace("2026/12", "2027/01")
    later = text.replace(link, f"{december}</li>\\n{link}", 1)

    listing = expected_keys(
        graph=graph,
        clock=FrozenClock(at=AFTER_EVERY_KEY),
        discovered={
            **offered(),
            f"{RAW_PREFIX}{AE}": frozenset(_offers(asset=AE, text=later)),
        },
    )

    assert [each.key for each in listing[AE]][-3:] == ["2026-10", "2026-11", "2026-12"]


def test_a_revised_month_is_found_at_its_new_file() -> None:
    # A revision is uploaded under a new name, and its link replaces the old
    revised = f"{UPLOADS}/2027/01/November-2026-Revised-CSV-fixture.csv"
    later = _listing(asset=AE).replace(NOVEMBER, revised, 1)

    assert _offers(asset=AE, text=later)["2026-11"] == revised


@pytest.mark.parametrize(
    ("old", "new"),
    [
        pytest.param(
            "Monthly A&amp;E July 2025 (revised 13.11.25) (CSV",
            "A&amp;E monthly July 2025 (revised 13.11.25) (CSV",
            id="a month named otherwise",
        ),
        pytest.param(
            "2025/08/July-2025-CSV-fixture.csv",
            "2025/08/July-2025.xlsx",
            id="a month's file a spreadsheet",
        ),
    ],
)
def test_a_month_the_page_no_longer_names_fails_the_listing(old: str, new: str) -> None:
    text = _listing(asset=AE)
    assert old in text

    with pytest.raises(FetchError) as raised:
        _offers(asset=AE, text=text.replace(old, new, 1))

    assert (
        "links to no file for 2025-07, of the month keys from its start, 2024-10"
        in str(raised.value)
    )


def test_a_year_page_laid_out_otherwise_fails_the_listing() -> None:
    pages = json.loads(_listing(asset=AE))
    pages[0]["content"] = pages[0]["content"]["rendered"]

    with pytest.raises(FetchError) as raised:
        _offers(asset=AE, text=json.dumps(pages))

    assert "answered with a page without its link and the html of its content" in str(
        raised.value
    )


def test_pages_that_name_no_month_fail_the_listing() -> None:
    text = _listing(asset=AE).replace("Monthly A&amp;E", "Accident and emergency")

    with pytest.raises(FetchError) as raised:
        _offers(asset=AE, text=text)

    assert "links to no file named as a month key" in str(raised.value)


@pytest.mark.parametrize("asset", [*WORKBOOKS, *BELOW_TOTALS, *VACCINATIONS])
def test_the_workbooks_hold_no_real_rows(asset: str) -> None:
    built = every_key(asset=asset)
    # A treatment function's code is the national list's, as C_100, not an
    # organisation's
    codes = [
        name
        for name in built.columns
        if name.endswith("_code") and not name.startswith("treatment")
    ]
    names = [
        name for name in built.columns if name.endswith("_name") or name == "region"
    ]

    for name in codes:
        assert all(
            each in ENGLANDS or each.startswith(FAKE_CODE) for each in built[name]
        )
    for name in names:
        assert all(each in ENGLANDS or FAKE_NAME in each for each in built[name])


def _headings(*, asset: str, into: Path) -> dict[Key, list[str]]:
    # The header of each key's table, as the build reads it
    layout = layout_of(source=declared_source(asset=asset))
    return {
        key: read_sheet_table(path=served(raw=raw, into=into), layout=layout)
        .collect_schema()
        .names()
        for key, raw in fixtures(asset=asset).items()
    }


@pytest.mark.parametrize(
    "asset", [*WORKBOOKS, *BELOW_TOTALS, WAITING_LISTS, *NEWEST_WORKBOOKS]
)
def test_each_workbook_is_headed_as_the_source_is(tmp_path: Path, asset: str) -> None:
    # A cell to each column the key's file has, in the declared order, each by
    # one of the names its column is read by, as some releases head a column
    # otherwise and some have a column others do not; but the flags the reader
    # adds beside the figures that may stand past a cap
    table = declared_table(asset=asset)
    capped = capped_figures_of(source=declared_source(asset=asset)) or ()
    added = {capped_flag(column=name) for name in capped}
    for key, heading in _headings(asset=asset, into=tmp_path).items():
        names = [
            each
            for name, each in table.read_names().items()
            if table.columns[name].held_in(key=key) and name not in added
        ]
        assert len(heading) == len(names), heading
        assert all(cell in each for cell, each in zip(heading, names, strict=True)), (
            heading
        )


# Each measure's first month: new periods' first published, incomplete
# pathways' the last XLS one whose layout is checked, and the others' the
# first of Total 65 plus weeks
RTT_STARTS = {
    INCOMPLETE: _Month(year=2022, month=9),
    ADMITTED: _Month(year=2022, month=10),
    NON_ADMITTED: _Month(year=2022, month=10),
    NEW_PERIODS: _Month(year=2016, month=4),
}
LAST_RTT = _Month(year=2026, month=10)
# Each measure's months whose files are XLS workbooks, as the real page links
# them: every month to September 2022, April 2023, and admitted pathways' May
# 2023
XLS_MONTHS = {
    INCOMPLETE: {"2022-09", "2023-04"},
    ADMITTED: {"2023-04", "2023-05"},
    NON_ADMITTED: {"2023-04"},
    NEW_PERIODS: _months(
        first=_Month(year=2016, month=4), last=_Month(year=2022, month=9)
    )
    | {"2023-04"},
}


@pytest.mark.parametrize(("asset", "file"), RTT.items())
def test_each_rtt_listing_offers_its_own_measures_months_from_its_start(
    asset: str, file: str
) -> None:
    # Not the other measures' files of the same months, the commissioners', the
    # zips of CSV files or the months before the start; an XLS workbook where
    # its measure's source takes one
    offers = _offers(asset=asset, text=_listing(asset=asset))

    assert set(offers) == _months(first=RTT_STARTS[asset], last=LAST_RTT)
    assert all(f"/{file}-" in url for url in offers.values())
    in_xls = {key for key, url in offers.items() if url.endswith(".xls")}
    assert in_xls == XLS_MONTHS[asset]


@pytest.mark.parametrize(
    ("asset", "types"),
    [
        (INCOMPLETE, {XLSX, XLS}),
        (ADMITTED, {XLSX, XLS}),
        (NON_ADMITTED, {XLSX, XLS}),
        (NEW_PERIODS, {XLSX, XLS}),
    ],
)
def test_each_rtt_source_takes_a_workbook_of_its_months_types(
    asset: str, types: set[str]
) -> None:
    # So an XLS workbook served as one is not refused as an error page
    assert media_types_of(source=declared_source(asset=asset)) == types


# How an XLS file writes a median or a percentile past the last band, where
# an XLSX file holds the number 104 under a format that shows it so, as the
# owners decided on 2027-01-02 read as the cap, 104, the cap kept beside it
PAST_LAST_BAND = "104+"
CAP = 104


def _as_xls(
    *,
    asset: str,
    raw: Path,
    into: Path,
    dropped: str | None,
    past_last_band: str | None,
) -> Path:
    # A fixture's sheet of providers written as an XLS workbook, as NHS
    # England wrote its months to September 2022: each cell below the header
    # of a column the table declares a number a number, as the source writes
    # them, but a text the column reads as null, or a figure past its cap, as
    # an XLSX file's format shows it, which an XLS file writes as text, and the
    # rest text; less the header's last column where it names one, as a month
    # before it was added; and, where it names a column, that column's first
    # figure written as a wait past the last band, as an XLS file writes it
    layout = layout_of(source=declared_source(asset=asset))
    table = declared_table(asset=asset)
    figures = {
        each: table.columns[name]
        for name, names in table.read_names().items()
        if table.columns[name].dtype != DType.STR
        for each in names
    }
    cells = read_sheet(path=served(raw=raw, into=into), sheet=layout.sheet)
    header = layout.header.row
    last = cells.first_column + len(cells.columns) - 1
    if dropped is not None:
        assert cells.text(cell=Cell(row=header, column=last)) == dropped
        last -= 1
    headings = {
        column: one_line(text=text)
        for column in range(cells.first_column, last + 1)
        if (text := cells.text(cell=Cell(row=header, column=column))) is not None
    }
    written: dict[str, str | float] = {}
    for column in range(cells.first_column, last + 1):
        figure = figures.get(headings.get(column, ""))
        for row, text in enumerate(cells.column(number=column), start=1):
            if text is None:
                continue
            number = (
                figure is not None
                and row > header
                and text not in figure.nulls
                and not text.endswith(CAP_MARK)
            )
            written[f"{column_letters(column=column)}{row}"] = (
                float(text) if number else text
            )
    if past_last_band is not None:
        column = next(each for each, name in headings.items() if name == past_last_band)
        written[f"{column_letters(column=column)}{layout.first_row}"] = PAST_LAST_BAND
    path = into / f"{raw.name}.xls"
    path.write_bytes(xls(sheets=[Sheet(name=layout.sheet, cells=written)]))
    return path


@pytest.mark.parametrize("asset", RTT)
def test_an_xls_month_is_read_as_an_xlsx_one_is(tmp_path: Path, asset: str) -> None:
    # The same cells, as XLS, build the same table, a wait an XLSX cell's
    # format shows past its cap, as 104+, as an XLS file writes it as text
    key = AFTER
    raw = fixtures(asset=asset)[key]
    written = _as_xls(
        asset=asset, raw=raw, into=tmp_path, dropped=None, past_last_band=None
    )

    built = collected(asset=asset, key=key, raw=written)

    assert built.equals(collected(asset=asset, key=key, raw=raw))


def test_incomplete_pathways_before_october_2022_give_no_65_week_total(
    tmp_path: Path,
) -> None:
    # As September 2022's XLS workbook, February 2025's fixture less its last
    # column, Total 65 plus weeks, which October 2022 added
    written = _as_xls(
        asset=INCOMPLETE,
        raw=fixtures(asset=INCOMPLETE)[BEFORE],
        into=tmp_path,
        dropped=OVER_65_WEEKS,
        past_last_band=None,
    )

    month = collected(asset=INCOMPLETE, key=FIRST_XLS, raw=written)

    assert month["over_65_weeks"].is_null().all()
    assert month["over_78_weeks"].null_count() == 0


def test_a_month_of_the_65_week_total_must_have_it(tmp_path: Path) -> None:
    written = _as_xls(
        asset=INCOMPLETE,
        raw=fixtures(asset=INCOMPLETE)[BEFORE],
        into=tmp_path,
        dropped=OVER_65_WEEKS,
        past_last_band=None,
    )

    with pytest.raises(CleanError) as refused:
        collected(asset=INCOMPLETE, key="2022-10", raw=written)

    assert f"{OVER_65_WEEKS} not in the table" in str(refused.value)


def test_a_month_before_the_65_week_total_must_not_have_it(tmp_path: Path) -> None:
    written = _as_xls(
        asset=INCOMPLETE,
        raw=fixtures(asset=INCOMPLETE)[BEFORE],
        into=tmp_path,
        dropped=None,
        past_last_band=None,
    )

    with pytest.raises(CleanError) as refused:
        collected(asset=INCOMPLETE, key=FIRST_XLS, raw=written)

    assert (
        f"the source has {OVER_65_WEEKS}, declared absent from key {FIRST_XLS}"
        in str(refused.value)
    )


@pytest.mark.parametrize(
    ("asset", "name"),
    [
        (INCOMPLETE, "percentile_92_weeks"),
        (ADMITTED, "percentile_95_weeks"),
        (NON_ADMITTED, "median_weeks"),
    ],
)
def test_a_wait_past_the_last_band_written_as_text_is_read_as_its_cap(
    tmp_path: Path, asset: str, name: str
) -> None:
    # As an XLS month writes it, in a row whose XLSX cell is no cap: read as
    # the cap, 104, and flagged capped, every other cell as the XLSX month's
    raw = fixtures(asset=asset)[AFTER]
    column = declared_table(asset=asset).source_names()[name]
    written = _as_xls(
        asset=asset, raw=raw, into=tmp_path, dropped=None, past_last_band=column
    )
    flag = capped_flag(column=name)

    month = collected(asset=asset, key=AFTER, raw=written)

    xlsx = collected(asset=asset, key=AFTER, raw=raw)
    assert not xlsx[flag][0]
    assert month[name][0] == CAP
    assert month[flag][0]
    assert month[1:].equals(xlsx[1:])


@pytest.mark.parametrize("asset", [ADMITTED, NON_ADMITTED])
def test_a_wait_an_xlsx_format_shows_past_its_cap_is_read_as_the_cap(
    asset: str,
) -> None:
    # 104, the cap, flagged so beside it, as October 2026's fixture gives one
    # provider's 95th percentile of its services named Other; every other
    # figure not capped
    month = collected(asset=asset, key=AFTER, raw=fixtures(asset=asset)[AFTER])
    capped = month.filter(month["percentile_95_weeks_capped"])

    assert capped["treatment_function_code"].to_list() == ["X02"]
    assert capped["percentile_95_weeks"].to_list() == [CAP]
    assert not month["median_weeks_capped"].any()


def test_both_virtual_ward_tables_are_read_from_one_file_a_month() -> None:
    # Not the national time series of each year, or the months of 2024-25,
    # before the sheet of providers
    provider, icb = (
        _offers(asset=asset, text=_listing(asset=asset)) for asset in VIRTUAL_WARDS
    )

    assert set(provider) == _months(
        first=_Month(year=2025, month=4), last=_Month(year=2026, month=11)
    )
    assert provider == icb


def test_a_provider_renamed_in_the_month_is_given_under_both_names() -> None:
    month = collected(
        asset=PROVIDERS, key="2026-10", raw=fixtures(asset=PROVIDERS)["2026-10"]
    )
    renamed = month.filter(month["provider_code"] == "0F6")

    assert renamed["provider_name"].to_list() == [
        "FIXTURE RIVER COMMUNITY HEALTH AND CARE NHS TRUST",
        "FIXTURE MARSH COMMUNITY HEALTH NHS TRUST",
    ]
    assert renamed["capacity"].to_list() == [35, 0]


@pytest.mark.parametrize("asset", VIRTUAL_WARDS)
def test_an_occupancy_past_the_capacity_or_not_reported_is_null(asset: str) -> None:
    built = every_key(asset=asset)
    unread = built.filter(built["occupancy"].is_null())

    assert unread.height
    assert all(
        patients > capacity or not capacity
        for patients, capacity in unread.select("patients", "capacity").iter_rows()
    )


def test_the_share_over_52_weeks_is_null_in_the_months_before_it_was_added() -> None:
    month = collected(
        asset=INCOMPLETE, key=BEFORE, raw=fixtures(asset=INCOMPLETE)[BEFORE]
    )

    # The share alone, as the count over 52 weeks is still given
    assert month["share_over_52_weeks"].is_null().all()
    assert month["over_52_weeks"].null_count() == 0


def test_a_month_before_the_share_over_52_weeks_was_added_must_not_have_it() -> None:
    # As a later month's file at its link would
    with pytest.raises(CleanError) as refused:
        collected(asset=INCOMPLETE, key=BEFORE, raw=fixtures(asset=INCOMPLETE)[AFTER])

    assert f"the source has % 52 plus weeks, declared absent from key {BEFORE}" in str(
        refused.value
    )


@dataclass(frozen=True, kw_only=True)
class _Copy:
    # A part of one example that another holds too, as the source serves both
    # one file: an example reads its fixture from its own folder alone, so
    # each holds a copy, and the copies are held alike
    asset: str
    of: str
    part: str

    def named(self) -> str:
        return f"{self.asset}-{self.part}"


FIRST_RTT, *OTHER_RTT = RTT
# The RTT measures' listing, both virtual ward tables' listing and workbooks,
# the ambulance work area's page, which both its series are read from,
# mixed-sex accommodation's data page, which its files by site and its time
# series are read from, the specialist advice page, which both its files
# are read from, and the page of VTE's workbooks, which both its tables list
COPIES = [
    *(_Copy(asset=asset, of=FIRST_RTT, part=LISTING) for asset in OTHER_RTT),
    *(
        _Copy(asset=VIRTUAL_WARDS[1], of=PROVIDERS, part=part)
        for part in (LISTING, RAW)
    ),
    _Copy(asset=OUTCOMES, of=SYSTEM, part=LISTING),
    _Copy(asset=TIME_SERIES, of=SITES, part=LISTING),
    _Copy(asset=ADVICE_BY_ICB, of=ADVICE_BY_PROVIDER, part=LISTING),
    _Copy(asset=BEFORE_2011, of=BEFORE_2012, part=LISTING),
]


def _held(*, path: Path) -> dict[str, bytes]:
    # A file's bytes, or those of each file in a folder, by its path there
    if path.is_file():
        return {path.name: path.read_bytes()}
    files = sorted(each for each in path.rglob("*") if each.is_file())
    return {each.relative_to(path).as_posix(): each.read_bytes() for each in files}


@pytest.mark.parametrize("copy", COPIES, ids=[each.named() for each in COPIES])
def test_examples_of_one_source_file_hold_the_same_copy(copy: _Copy) -> None:
    # So a copy edited alone, as for a new month or a cell put right, fails
    # here rather than leave the other example testing another file
    held = _held(path=EXAMPLES / copy.asset / copy.part)

    assert held == _held(path=EXAMPLES / copy.of / copy.part)


@pytest.mark.parametrize(
    ("asset", "column"), [(SITES, "breaches"), (CENTRES, "year_to_date")]
)
def test_a_column_one_release_heads_otherwise_is_read_by_either_name(
    tmp_path: Path, asset: str, column: str
) -> None:
    # August 2025 writes the notes defining its breaches as digits, not
    # superscripts, and a year once over heads its sum Year, not Year to date
    last = {heading[-1] for heading in _headings(asset=asset, into=tmp_path).values()}

    assert last == set(declared_table(asset=asset).read_names()[column])


@pytest.mark.parametrize("asset", BELOW_TOTALS)
def test_no_total_above_the_rows_is_read_as_a_row(asset: str) -> None:
    built = every_key(asset=asset)
    texts = [name for name, dtype in built.schema.items() if dtype == pl.String]

    assert built.height
    assert not [name for name in texts if TOTALS & set(built[name])]


def test_the_mixed_sex_accommodation_listing_offers_every_month_from_june_2025() -> (
    None
):
    # Not May 2025's, linked to a macro-enabled workbook, the months before
    # it, or the time series
    offers = _offers(asset=SITES, text=_listing(asset=SITES))

    assert set(offers) == _months(
        first=_Month(year=2025, month=6), last=_Month(year=2026, month=10)
    )
    assert all("/MSA-" in url and "Time-Series" not in url for url in offers.values())


def test_the_imaging_listing_offers_each_year_from_2018_by_either_name() -> None:
    # Table 1 is linked as DID Table 1 some years and Table 1 others; not the
    # other tables, the provisional ones of 2026-27, named by their day, or
    # 2017-18's tables 1a to 1l
    offers = _offers(asset=IMAGING, text=_listing(asset=IMAGING))

    assert set(offers) == {str(year) for year in range(2018, 2026)}
    assert all("Table-1-20" in url for url in offers.values())


def test_the_centres_listing_offers_each_year_from_2025() -> None:
    # Not the CSV files of the same years, the time series, the summaries of
    # submissions, or the one file of 2021-22 to 2024-25
    offers = _offers(asset=CENTRES, text=_listing(asset=CENTRES))

    assert set(offers) == {"2025", "2026"}
    assert all(
        "/CDC-Activity-by-Provider-202" in url and url.endswith(".xlsx")
        for url in offers.values()
    )


def test_the_year_under_way_is_found_at_each_months_new_file() -> None:
    # The centres' file of 2026-27 is replaced each month under a new name
    october = f"{UPLOADS}/2026/12/CDC-Activity-by-Provider-2026-27_October-fixture.xlsx"
    november = october.replace("2026/12", "2027/01").replace("October", "November")
    text = _listing(asset=CENTRES)
    assert october in text

    offers = _offers(asset=CENTRES, text=text.replace(october, november, 1))

    assert offers["2026"] == november


def test_the_months_still_to_come_are_null() -> None:
    # 2026-27's file holds April to October, and 2025-26's every month
    to_come = ["november", "december", "january", "february", "march"]
    for key, raw in fixtures(asset=CENTRES).items():
        year = collected(asset=CENTRES, key=key, raw=raw)
        empty = [name for name in year.columns if year[name].null_count()]

        assert empty == (to_come if key == "2026" else [])


def test_a_suppressed_count_and_a_month_without_data_are_null() -> None:
    # A count below 3 is written *, and a month a provider sent nothing for
    # . to 2021-22 and left blank since
    for key, raw in fixtures(asset=IMAGING).items():
        year = collected(asset=IMAGING, key=key, raw=raw)
        once = year.filter(year["modality"].str.starts_with("Single Photon"))
        suppressed = year.filter(year["modality"].str.starts_with("Positron"))

        assert once.select("april", "may", "march", "year").row(0) == (5, None, None, 5)
        assert suppressed.select("may", "august").row(0) == (None, None)


def test_the_waiting_lists_hold_no_real_organisation() -> None:
    built = every_key(asset=WAITING_LISTS)
    england = built.filter(built["organisation_type"] == "National")
    others = built.filter(built["organisation_type"] != "National")

    assert england["organisation_name"].to_list() == ["England", "England"]
    assert england["organisation_code"].null_count() == england.height
    assert all(code.startswith(FAKE_CODE) for code in others["organisation_code"])
    assert all(FAKE_NAME in name for name in others["organisation_name"])


def test_a_service_is_given_for_england_alone_where_it_would_disclose() -> None:
    built = every_key(asset=WAITING_LISTS)
    others = built.filter(built["organisation_type"] != "National")

    for name in ("adult_safeguarding", "cyp_looked_after_children", "cyp_safeguarding"):
        assert built[name].null_count() == others.height, name


def test_the_waiting_lists_offer_each_month_of_its_financial_year() -> None:
    # January to March of 2025-26 are 2026's, and the months before February
    # 2025 are passed over, as January 2025's header is a row lower
    offers = _offers(asset=WAITING_LISTS, text=_listing(asset=WAITING_LISTS))

    assert set(offers) == _months(
        first=_Month(year=2025, month=2), last=_Month(year=2026, month=10)
    )
    assert offers["2026-01"].endswith("-2025-26-January-fixture.xlsx")
    assert offers["2026-04"].endswith("-2026-27-April-fixture.xlsx")


def test_a_month_after_december_is_a_key_of_the_next_year() -> None:
    text = _listing(asset=WAITING_LISTS)
    october = "Community-health-services-waiting-lists-2026-27-October"
    link = (
        f'<li><a href=\\"{UPLOADS}/2026/12/{october}-fixture.xlsx\\">{october}</a></li>'
    )
    assert link in text
    later = [
        link.replace("October", month).replace("2026/12", folder)
        for month, folder in (
            ("January", "2027/03"),
            ("December", "2027/02"),
            ("November", "2027/01"),
        )
    ]

    offers = _offers(
        asset=WAITING_LISTS, text=text.replace(link, "\\n".join([*later, link]), 1)
    )

    assert list(offers)[-3:] == ["2026-11", "2026-12", "2027-01"]
    assert offers["2027-01"].endswith("-2026-27-January-fixture.xlsx")


def test_the_vte_fixture_holds_no_real_provider() -> None:
    built = every_key(asset=VTE)

    assert all(code.startswith(FAKE_CODE) for code in built["org_code"])
    for name in ("org_name", "region"):
        assert all(FAKE_NAME in each for each in built[name]), name
    # Null in the files of January 2025, which give none
    assert all(FAKE_NAME in each for each in built["icb_name"].drop_nulls())


def test_each_vte_key_holds_the_months_of_its_quarter() -> None:
    # A revision's as well as a quarter's first file's
    for key, raw in fixtures(asset=VTE).items():
        first = publication_of(key=key).first_day
        built = collected(asset=VTE, key=key, raw=raw)

        assert set(built["month"]) == {
            date(first.year, first.month + each, 1)
            for each in range(MONTHS // QUARTERS)
        }
        assert set(built["quarter"]) == {first}


def test_each_vte_key_says_the_day_its_file_was_revised() -> None:
    revised = {
        key: set(collected(asset=VTE, key=key, raw=raw)["revised_on"])
        for key, raw in fixtures(asset=VTE).items()
    }

    assert revised == {
        "2024-Q2": {None},
        "2024-Q2-revised-2025-04-10": {date(2025, 4, 10)},
        "2024-Q2-revised-2025-08-14": {date(2025, 8, 14)},
        "2024-Q3": {None},
        "2024-Q3-revised-2025-04-10": {date(2025, 4, 10)},
        "2024-Q3-revised-2025-08-14": {date(2025, 8, 14)},
        "2024-Q4": {None},
        "2024-Q4-revised-2025-04-10": {date(2025, 4, 10)},
        "2024-Q4-revised-2025-08-14": {date(2025, 8, 14)},
        "2025-Q1": {None},
        "2025-Q1-revised-2025-08-14": {date(2025, 8, 14)},
        "2025-Q2": {None},
        "2025-Q2-revised-2026-02-12": {date(2026, 2, 12)},
        "2025-Q3": {None},
        "2025-Q3-revised-2026-02-12": {date(2026, 2, 12)},
        "2025-Q4": {None},
        "2025-Q4-revised-2026-08-13": {date(2026, 8, 13)},
        "2026-Q1": {None},
        "2026-Q1-revised-2026-08-13": {date(2026, 8, 13)},
        "2026-Q2": {None},
        "2026-Q3": {None},
    }


def test_each_vte_file_of_2024_25_is_read_in_the_layout_of_its_day() -> None:
    # The private hospital, in every file of 2024-25, has an ICB, an operator
    # and a standard met or not where its file gives them, and none where it
    # does not
    every = fixtures(asset=VTE)
    of_2024_25 = [key for key in every if key < "2025-Q2"]
    columns = frozenset({"icb_name", "operated_by", "standard_met"})
    absent = {}
    for key in of_2024_25:
        built = collected(asset=VTE, key=key, raw=every[key])
        private = built.filter(pl.col("org_code") == "0D4E5")
        assert private.height == MONTHS // QUARTERS
        absent[key] = {name for name in columns if private[name].is_null().any()}

    assert absent == {
        **dict.fromkeys(of_2024_25, frozenset()),
        **dict.fromkeys(JANUARY_2025, columns),
        **dict.fromkeys(SPRING_2025, frozenset({"standard_met"})),
    }


def test_an_nhs_trust_is_an_acute_trust_in_the_vte_files_of_january_2025() -> None:
    every = fixtures(asset=VTE)
    kinds = {
        key: set(collected(asset=VTE, key=key, raw=every[key])["org_type"])
        for key in ("2024-Q2", "2024-Q2-revised-2025-04-10")
    }

    assert kinds == {
        "2024-Q2": {"Acute trust", "Independent provider"},
        "2024-Q2-revised-2025-04-10": {
            "NHS acute care provider",
            "Independent provider",
        },
    }


def test_vte_alone_of_the_page_listings_lists_parents() -> None:
    # Only the _fields=id of its url sends it through a second request, so
    # its declaration is held to it here, as its example's listing is the
    # second request's answer
    graph = load_graph(directory=DATASETS)
    listings = {
        name: each.keys.listing
        for name, each in graph.declarations.items()
        if isinstance(each.keys, DiscoveredKeys)
        and isinstance(each.keys.listing, PageListing)
    }

    assert len(listings) > 1
    assert [name for name, each in listings.items() if lists_parents(listing=each)] == [
        VTE
    ]


def test_vte_asks_for_its_year_pages_then_the_pages_under_them() -> None:
    keys = declaration(asset=VTE).keys
    assert isinstance(keys, DiscoveredKeys)
    assert isinstance(keys.listing, PageListing)
    pages = "https://www.england.nhs.uk/statistics/wp-json/wp/v2/pages"
    years = json.dumps([{"id": 32}, {"id": 31}])

    assert pages_asked(listing=keys.listing) == (
        f"{pages}?parent=40937&_fields=id&per_page=100"
    )
    assert children_asked(text=years, listing=keys.listing) == (
        f"{pages}?parent=31,32&_fields=link,content,date_gmt&per_page=100"
    )


def test_the_vte_listing_offers_every_file_of_each_quarter_from_2024_25() -> None:
    # Each quarter's first file and its revisions, each on a page of its own,
    # one of August 2025 linked as VTE risk assessment-2024-25, and 2026-27's
    # two; 2025-26's and 2026-27's at the files they were held at before
    # 2024-25's were read
    offers = _offers(asset=VTE, text=_listing(asset=VTE))

    file = "VTE-Risk-Assessment"
    january = f"{UPLOADS}/2025/01/vte-risk-assessment-2024-25-quarter"
    assert offers == {
        "2024-Q2": f"{january}-1-fixture.csv",
        "2024-Q2-revised-2025-04-10": (
            f"{UPLOADS}/2025/04/{file}-2024-25-Quarter-1-revised-fixture.csv"
        ),
        "2024-Q2-revised-2025-08-14": (
            f"{UPLOADS}/2025/08/{file}-2024-25-Quarter-1-revised-2025-08-14-fixture.csv"
        ),
        "2024-Q3": f"{january}-2-fixture.csv",
        "2024-Q3-revised-2025-04-10": (
            f"{UPLOADS}/2025/04/{file}-2024-25-Quarter-2-revised-fixture.csv"
        ),
        "2024-Q3-revised-2025-08-14": (
            f"{UPLOADS}/2025/08/{file}-2024-25-Quarter-2-revised-2025-08-14-fixture.csv"
        ),
        "2024-Q4": f"{UPLOADS}/2025/03/{file}-2024-25-Quarter-3-fixture.csv",
        "2024-Q4-revised-2025-04-10": (
            f"{UPLOADS}/2025/04/{file}-2024-25-Quarter-3-revised-fixture.csv"
        ),
        "2024-Q4-revised-2025-08-14": (
            f"{UPLOADS}/2025/08/{file}-2024-25-Quarter-3-revised-2025-08-14-fixture.csv"
        ),
        "2025-Q1": f"{UPLOADS}/2025/06/{file}-2024-25-Quarter-4-fixture.csv",
        "2025-Q1-revised-2025-08-14": (
            f"{UPLOADS}/2025/08/{file}-2024-25-Quarter-4-revised-2025-08-14-fixture.csv"
        ),
        "2025-Q2": f"{UPLOADS}/2025/09/{file}-2025-26-Quarter-1-fixture.csv",
        "2025-Q2-revised-2026-02-12": (
            f"{UPLOADS}/2026/02/{file}-2025-26-Quarter-1-revised-2026-02-12-fixture.csv"
        ),
        "2025-Q3": f"{UPLOADS}/2025/12/{file}-2025-26-Quarter-2-fixture.csv",
        "2025-Q3-revised-2026-02-12": (
            f"{UPLOADS}/2026/02/{file}-2025-26-Quarter-2-revised-2026-02-12-fixture.csv"
        ),
        "2025-Q4": f"{UPLOADS}/2026/03/{file}-2025-26-Quarter-3-fixture.csv",
        "2025-Q4-revised-2026-08-13": (
            f"{UPLOADS}/2026/08/{file}-2025-26-Quarter-3-fixture.csv"
        ),
        "2026-Q1": f"{UPLOADS}/2026/05/{file}-2025-26-Quarter-4-fixture.csv",
        "2026-Q1-revised-2026-08-13": (
            f"{UPLOADS}/2026/08/{file}-2025-26-Quarter-4-fixture.csv"
        ),
        "2026-Q2": f"{UPLOADS}/2026/08/{file}-2026-27-Quarter-1-fixture.csv",
        "2026-Q3": f"{UPLOADS}/2026/12/{file}-2026-27-Quarter-2-fixture.csv",
    }


def _vte_page(
    *, quarter: int, folder: str, text: str, published: str
) -> dict[str, object]:
    # A quarter's page of 2026-27, laid out as the fixture's others
    pages = json.loads(_listing(asset=VTE))
    page = pages[0]
    file = f"VTE-Risk-Assessment-2026-27-Quarter-{quarter}-fixture.csv"
    html = page["content"]["rendered"]
    html = html.replace(
        "2026/12/VTE-Risk-Assessment-2026-27-Quarter-2-fixture.csv", f"{folder}/{file}"
    )
    html = html.replace("VTE risk assessment 2026-27: Quarter 2 (CSV, 133KB)", text)
    return {"date_gmt": published, "link": page["link"], "content": {"rendered": html}}


def test_a_new_quarters_page_is_a_new_key() -> None:
    pages = json.loads(_listing(asset=VTE))
    third = _vte_page(
        quarter=3,
        folder="2027/03",
        text="VTE risk assessment 2026-27: Quarter 3 (CSV, 140KB)",
        published="2027-03-11T09:30:00",
    )

    offers = _offers(asset=VTE, text=json.dumps([third, *pages]))

    assert list(offers)[-3:] == ["2026-Q2", "2026-Q3", "2026-Q4"]


def test_a_revision_of_a_quarter_held_is_a_new_key_beside_it() -> None:
    # As NHS England will revise 2026-27's first two quarters, about February
    # 2027, on a page of its own: the quarter keeps its key and its file, so
    # a store holding it does not fetch it again
    pages = json.loads(_listing(asset=VTE))
    before = _offers(asset=VTE, text=json.dumps(pages))
    revised = _vte_page(
        quarter=1,
        folder="2027/02",
        text="VTE risk assessment 2026-27: Quarter 1 (revised 2027-02-11) (CSV, 150KB)",
        published="2027-02-11T09:30:05",
    )

    offers = _offers(asset=VTE, text=json.dumps([revised, *pages]))

    assert offers == {
        **before,
        "2026-Q2-revised-2027-02-11": (
            f"{UPLOADS}/2027/02/VTE-Risk-Assessment-2026-27-Quarter-1-fixture.csv"
        ),
    }


def test_two_files_of_a_quarter_on_one_page_fail_the_listing() -> None:
    # Neither says it is a revision, so which is the quarter's is not for a
    # run to choose
    pages = json.loads(_listing(asset=VTE))
    page = pages[0]
    html = page["content"]["rendered"]
    link = "VTE risk assessment 2026-27: Quarter 2 (CSV, 133KB)</a></li>"
    copy = f'{link}\n<li><a href="/statistics/copy.csv">{link}'
    twice = {**page, "content": {"rendered": html.replace(link, copy, 1)}}

    with pytest.raises(FetchError) as raised:
        _offers(asset=VTE, text=json.dumps([twice, *pages[1:]]))

    assert "links to more than one file for 2026-Q3: " in str(raised.value)


# Each quarter's file published last, of VTE's example: its revision, or, for
# a quarter not revised, its first
PUBLISHED_LAST = [
    "2024-Q2-revised-2025-08-14",
    "2024-Q3-revised-2025-08-14",
    "2024-Q4-revised-2025-08-14",
    "2025-Q1-revised-2025-08-14",
    "2025-Q2-revised-2026-02-12",
    "2025-Q3-revised-2026-02-12",
    "2025-Q4-revised-2026-08-13",
    "2026-Q1-revised-2026-08-13",
    "2026-Q2",
    "2026-Q3",
]


def _latest(*, location: Path) -> pl.DataFrame:
    inputs = derived_inputs(asset=VTE_LATEST, key=ALL_KEY, location=location)
    build = derived_build(declaration=declaration(asset=VTE_LATEST))
    return build.frame(inputs=inputs).collect()


def test_the_latest_vte_reads_every_file_of_every_quarter() -> None:
    assert derived_keys(asset=VTE_LATEST) == {
        ALL_KEY: {VTE: tuple(fixtures(asset=VTE))}
    }


def test_the_latest_vte_holds_each_quarters_file_published_last(
    tmp_path: Path,
) -> None:
    every = fixtures(asset=VTE)
    expected = pl.concat(
        collected(asset=VTE, key=key, raw=every[key]) for key in PUBLISHED_LAST
    )

    latest = _latest(location=tmp_path)

    order = ["quarter", "org_code", "month"]
    assert latest.sort(order).equals(expected.sort(order))


def test_the_latest_vte_takes_a_revision_whole(tmp_path: Path) -> None:
    # A provider February 2026's revision of 2025-Q2 leaves out is left out of
    # that quarter, and one August 2026's revision of 2026-Q1 adds is taken
    every = fixtures(asset=VTE)
    left_out, added = "0D4E5", "0F6G7"
    first_of_q2 = collected(asset=VTE, key="2025-Q2", raw=every["2025-Q2"])
    first_of_q1 = collected(asset=VTE, key="2026-Q1", raw=every["2026-Q1"])

    latest = _latest(location=tmp_path)

    providers = dict(
        latest.group_by("quarter").agg(pl.col("org_code").unique()).iter_rows()
    )
    assert left_out in set(first_of_q2["org_code"])
    assert left_out not in providers[date(2025, 4, 1)]
    assert added not in set(first_of_q1["org_code"])
    assert added in providers[date(2026, 1, 1)]


def test_the_latest_vte_passes_every_check_against_its_inputs(
    tmp_path: Path,
) -> None:
    checks = derived_checks(
        subject=derived_subject(asset=VTE_LATEST, key=ALL_KEY, location=tmp_path)
    )

    assert [check for check in checks if not check.passed] == []


# VTE risk assessment's quarters before the collection stopped in 2020, each
# file in two sections and linked from its year's page itself: those of
# 2017-18 to 2019-20, each revision dated by its year's page, those of
# 2015-16 and 2016-17, each dated by its heading, and those of 2014-15, each
# dated by the last day its heading says
BEFORE_2020 = "nhs_england.vte_risk_assessment_before_2020"
BEFORE_2020_LATEST = "derived.vte_risk_assessment_before_2020_latest"
BEFORE_2017 = "nhs_england.vte_risk_assessment_before_2017"
BEFORE_2017_LATEST = "derived.vte_risk_assessment_before_2017_latest"
BEFORE_2015 = "nhs_england.vte_risk_assessment_before_2015"
BEFORE_2015_LATEST = "derived.vte_risk_assessment_before_2015_latest"
IN_SECTIONS = [BEFORE_2020, BEFORE_2017, BEFORE_2015]
LATEST_IN_SECTIONS = {
    BEFORE_2020_LATEST: BEFORE_2020,
    BEFORE_2017_LATEST: BEFORE_2017,
    BEFORE_2015_LATEST: BEFORE_2015,
    BEFORE_2012_LATEST: BEFORE_2012,
    BEFORE_2011_LATEST: BEFORE_2011,
}
ACUTE_TRUSTS = "Acute Trusts"
SECTIONS = {
    BEFORE_2020: {ACUTE_TRUSTS, "Independent Providers"},
    BEFORE_2017: {ACUTE_TRUSTS, "Independent Providers"},
    BEFORE_2015: {ACUTE_TRUSTS, "Independent Sector Providers"},
}
# The first file of 2018-19's fourth quarter, whose independent providers are
# headed with the third's months, as the real one's are
MISHEADED = "2019-Q1"


@pytest.mark.parametrize("asset", IN_SECTIONS)
def test_the_vte_fixtures_in_sections_hold_no_real_provider(asset: str) -> None:
    built = every_key(asset=asset)

    assert all(code.startswith(FAKE_CODE) for code in built["org_code"])
    for name in ("org_name", "region"):
        assert all(FAKE_NAME in each for each in built[name]), name


@pytest.mark.parametrize("asset", IN_SECTIONS)
def test_each_vte_file_in_sections_gives_a_row_for_each_provider_and_month(
    asset: str,
) -> None:
    # Its section's label as the file writes it, and each month its
    # section's heading names: those of its quarter, but for the independent
    # providers of the first file of 2018-19's fourth quarter
    for key, raw in fixtures(asset=asset).items():
        built = collected(asset=asset, key=key, raw=raw)
        first = publication_of(key=key).first_day
        months = {date(first.year, first.month + each, 1) for each in range(3)}

        assert set(built["org_type"]) == SECTIONS[asset], key
        assert built.height == built["org_code"].n_unique() * len(months), key
        assert set(built["quarter"]) == {first}, key
        acute = built.filter(pl.col("org_type") == ACUTE_TRUSTS)
        assert set(acute["month"]) == months, key
        if key != MISHEADED:
            assert set(built["month"]) == months, key


def test_the_first_file_of_2018_19s_fourth_quarter_keeps_its_headings() -> None:
    # As the file writes them, so its independent providers are of the
    # third quarter's months, and its revision's of the fourth's
    every = fixtures(asset=BEFORE_2020)
    months = {
        key: set(
            collected(asset=BEFORE_2020, key=key, raw=every[key]).filter(
                pl.col("org_type") == "Independent Providers"
            )["month"]
        )
        for key in (MISHEADED, "2019-Q1-revised-2021-05-07")
    }

    assert months == {
        MISHEADED: {date(2018, 10, 1), date(2018, 11, 1), date(2018, 12, 1)},
        "2019-Q1-revised-2021-05-07": {
            date(2019, 1, 1),
            date(2019, 2, 1),
            date(2019, 3, 1),
        },
    }


def test_a_vte_figure_before_2020_is_read_as_its_file_writes_it() -> None:
    # A count less its commas, a percentage less its sign, No Data as null, a
    # month of no admissions as 0.00%, one 0.00% beside counts that say
    # otherwise, and the quarter's group passed over, as its months' sum
    every = fixtures(asset=BEFORE_2020)
    built = pl.concat(
        collected(asset=BEFORE_2020, key=key, raw=every[key])
        for key in ("2018-Q1", "2018-Q4")
    )
    figures = ["assessed_admissions", "total_admissions", "assessed_percentage"]

    def first_month(*, code: str, quarter: date) -> tuple[object, ...]:
        rows = built.filter(
            (pl.col("org_code") == code) & (pl.col("quarter") == quarter)
        ).sort("month")
        return rows.select(figures).row(0)

    january, october = date(2018, 1, 1), date(2018, 10, 1)
    assert first_month(code="0A1", quarter=january) == (31_906, 34_020, 93.79)
    assert first_month(code="0C3", quarter=january) == (None, None, None)
    assert first_month(code="0E5F6", quarter=october) == (0, 0, 0.0)
    assert first_month(code="0B2", quarter=october) == (2_036, 2_254, 0.0)


def test_the_vte_listing_before_2020_offers_each_csv_its_year_pages_link() -> None:
    # Each first file and each revision linked as a CSV, a revision dated by
    # its year's page; 2018-19's first two revisions, linked as workbooks
    # alone, the files of 2016-17, named otherwise, and those of 2014-15,
    # before the start, are passed over
    offers = _offers(asset=BEFORE_2020, text=_listing(asset=BEFORE_2020))

    file = f"{UPLOADS}/2021/05/VTE-Risk-Assessment-Quarter"
    assert offers == {
        "2017-Q2": f"{file}-1-2017-18-CSV-46KB-fixture.csv",
        "2017-Q2-revised-2021-05-06": f"{file}-1-2017-18-Revised-CSV-46KB-fixture.csv",
        "2017-Q3": f"{file}-2-2017-18-CSV-46KB-fixture.csv",
        "2017-Q4": f"{file}-3-2017-18-CSV-46KB-fixture.csv",
        "2018-Q1": f"{file}-4-2017-18-CSV-46KB-fixture.csv",
        "2018-Q1-revised-2021-05-06": f"{file}-4-2017-18-Revised-CSV-46KB-fixture.csv",
        "2018-Q2": f"{file}-1-2018-19-CSV-46KB-fixture.csv",
        "2018-Q3": f"{file}-2-2018-19-CSV-46KB-fixture.csv",
        "2018-Q4": f"{file}-3-2018-19-CSV-46KB-fixture.csv",
        "2018-Q4-revised-2021-05-07": (
            f"{file}-3-2018-19_-_REVISED-CSV-46KB-fixture.csv"
        ),
        "2019-Q1": f"{file}-4-2018-19-CSV-46KB-fixture.csv",
        "2019-Q1-revised-2021-05-07": (
            f"{file}-4-2018-19_-_REVISED-CSV-46KB-fixture.csv"
        ),
        "2019-Q2": f"{file}-1-2019-20-CSV-46KB-fixture.csv",
        "2019-Q3": f"{file}-2-2019-20-CSV-46KB-fixture.csv",
        "2019-Q4": f"{file}-3-2019-20-CSV-46KB-fixture.csv",
    }


def test_each_vte_key_before_2020_says_the_day_its_year_page_was_put_up() -> None:
    revised = {
        key: set(collected(asset=BEFORE_2020, key=key, raw=raw)["revised_on"])
        for key, raw in fixtures(asset=BEFORE_2020).items()
        if "revised" in key
    }

    assert revised == {
        "2017-Q2-revised-2021-05-06": {date(2021, 5, 6)},
        "2018-Q1-revised-2021-05-06": {date(2021, 5, 6)},
        "2018-Q4-revised-2021-05-07": {date(2021, 5, 7)},
        "2019-Q1-revised-2021-05-07": {date(2021, 5, 7)},
    }


@pytest.mark.parametrize(("latest", "asset"), LATEST_IN_SECTIONS.items())
def test_the_latest_vte_in_sections_holds_each_quarters_file_published_last(
    tmp_path: Path, latest: str, asset: str
) -> None:
    # The key of a quarter's file revised last sorts after its others
    every = fixtures(asset=asset)
    last = {key.partition("-revised")[0]: key for key in sorted(every)}.values()
    expected = pl.concat(
        collected(asset=asset, key=key, raw=every[key]) for key in last
    )
    inputs = derived_inputs(asset=latest, key=ALL_KEY, location=tmp_path)
    build = derived_build(declaration=declaration(asset=latest))

    held = build.frame(inputs=inputs).collect()

    order = ["quarter", "org_code", "month"]
    assert derived_keys(asset=latest) == {ALL_KEY: {asset: tuple(every)}}
    assert held.sort(order).equals(expected.sort(order))


@pytest.mark.parametrize("latest", LATEST_IN_SECTIONS)
def test_the_latest_vte_in_sections_passes_every_check_against_its_inputs(
    tmp_path: Path, latest: str
) -> None:
    checks = derived_checks(
        subject=derived_subject(asset=latest, key=ALL_KEY, location=tmp_path)
    )

    assert [check for check in checks if not check.passed] == []


def test_a_vte_figure_before_2017_is_read_as_its_file_writes_it() -> None:
    # A provider's month as a whole percentage in 2015-16, its quarter's
    # passed over; a code less the mark the first file of 2015-16's third
    # quarter gives it and its revision does not; No Data as null; and a
    # month of no admissions as 0%
    every = fixtures(asset=BEFORE_2017)
    figures = ["assessed_admissions", "total_admissions", "assessed_percentage"]

    def first_month(*, key: Key, code: str) -> tuple[object, ...]:
        built = collected(asset=BEFORE_2017, key=key, raw=every[key])
        rows = built.filter(pl.col("org_code") == code).sort("month")
        return rows.select(figures).row(0)

    assert first_month(key="2015-Q2", code="0P1") == (23_044, 23_964, 96.0)
    assert first_month(key="2016-Q1", code="0P1") == (23_492, 24_498, 95.89)
    assert first_month(key="2015-Q4", code="0R2") == (12_636, 13_531, 93.0)
    assert first_month(key="2015-Q4-revised-2016-05-04", code="0R2") == (
        12_636,
        13_531,
        93.0,
    )
    assert first_month(key="2015-Q3", code="0S3") == (None, None, None)
    assert first_month(key="2015-Q3", code="0V5W6") == (0, 0, 0.0)


def test_a_vte_code_before_2017_is_read_less_its_mark_and_the_mark_kept() -> None:
    # The first file of 2015-16's third quarter writes one trust's code with
    # the * its note says marks data with quality issues, and its revision
    # and every other file write the code bare, so the trust is one provider
    # in both, marked in the first alone
    marked = {
        key: collected(asset=BEFORE_2017, key=key, raw=raw)
        .filter(pl.col("marked_quality_issues"))
        .select("org_code", "month")
        .rows()
        for key, raw in fixtures(asset=BEFORE_2017).items()
    }
    codes = {
        key: set(collected(asset=BEFORE_2017, key=key, raw=raw)["org_code"])
        for key, raw in fixtures(asset=BEFORE_2017).items()
        if key.startswith("2015-Q4")
    }

    months = [date(2015, 10, 1), date(2015, 11, 1), date(2015, 12, 1)]
    assert {key: rows for key, rows in marked.items() if rows} == {
        "2015-Q4": [("0R2", month) for month in months]
    }
    assert codes["2015-Q4"] == codes["2015-Q4-revised-2016-05-04"]


def test_the_vte_listing_before_2017_offers_each_csv_of_2015_16_and_2016_17() -> None:
    # Each first file and each revision linked as a CSV, however its link
    # writes the quarter and the year, 2015-16's first quarter's revision by
    # its first year alone; the workbooks, the files of 2014-15, before the
    # start, and those of 2017-18, which no name reads, are passed over
    offers = _offers(asset=BEFORE_2017, text=_listing(asset=BEFORE_2017))

    file = "VTE-Risk-Assessment-Quarter"
    may, december = f"{UPLOADS}/2015/05/{file}", f"{UPLOADS}/2015/12/{file}"
    june, year = f"{UPLOADS}/2016/06/{file}", f"{UPLOADS}/2016/09/{file}"
    since = f"{UPLOADS}/2021/04/{file}_-"
    assert offers == {
        "2015-Q2": f"{may}-1-2015-16-CSV-44KB-fixture.csv",
        "2015-Q2-revised-2015-12-05": (
            f"{december}-1-2015-1-Revised-CSV-44KB-fixture.csv"
        ),
        "2015-Q3": f"{may}-2-2015-16-CSV-44KB-fixture.csv",
        "2015-Q4": f"{december}-3-2015-16-CSV-44KB-fixture.csv",
        "2015-Q4-revised-2016-05-04": (
            f"{december}-3-2015-16-Revised-CSV-45KB-fixture.csv"
        ),
        "2016-Q1": f"{june}-4-2015-16-CSV-44KB-fixture.csv",
        "2016-Q2": f"{year}-1-2016-17-CSV-48KB-fixture.csv",
        "2016-Q2-revised-2017-05-23": f"{year}-1-2016-17-Revised-CSV-48KB-fixture.csv",
        "2016-Q3": f"{year}-2-2016-17-CSV-42KB-fixture.csv",
        "2016-Q3-revised-2017-05-23": f"{year}-2-2016-17-Revised-CSV-42KB-fixture.csv",
        "2016-Q4": f"{year}-3-2016-17-CSV-46KB-fixture.csv",
        "2016-Q4-revised-2018-11-20": (
            f"{since}_3_-2016-17-Revised-CSV-46KB-fixture.csv"
        ),
        "2017-Q1": f"{year}-4-2016-17-CSV-47KB-fixture.csv",
        "2017-Q1-revised-2018-11-20": (
            f"{since}_4_-2016-17-Revised-CSV-47KB-fixture.csv"
        ),
    }


def test_each_vte_revision_before_2017_says_the_day_its_heading_gives() -> None:
    # Not the day its year's page was put up, before the revisions it links to
    revised = {
        key: set(collected(asset=BEFORE_2017, key=key, raw=raw)["revised_on"])
        for key, raw in fixtures(asset=BEFORE_2017).items()
        if "revised" in key
    }

    assert revised == {
        "2015-Q2-revised-2015-12-05": {date(2015, 12, 5)},
        "2015-Q4-revised-2016-05-04": {date(2016, 5, 4)},
        "2016-Q2-revised-2017-05-23": {date(2017, 5, 23)},
        "2016-Q3-revised-2017-05-23": {date(2017, 5, 23)},
        "2016-Q4-revised-2018-11-20": {date(2018, 11, 20)},
        "2017-Q1-revised-2018-11-20": {date(2018, 11, 20)},
    }


def test_a_vte_figure_before_2015_is_read_as_its_file_writes_it() -> None:
    # A count padded with spaces or written bare, a percentage to one place
    # or none; and a month marked in place of its figures, as each file marks
    # it, its figures null and its mark kept beside them
    every = fixtures(asset=BEFORE_2015)
    columns = [
        "assessed_admissions",
        "total_admissions",
        "assessed_percentage",
        "marked_as",
    ]

    def month(*, key: Key, code: str, number: int) -> tuple[object, ...]:
        built = collected(asset=BEFORE_2015, key=key, raw=every[key])
        rows = built.filter(pl.col("org_code") == code).sort("month")
        return rows.select(columns).row(number)

    assert month(key="2014-Q2", code="0A1", number=0)[3] is None
    assert month(key="2014-Q2", code="0C3", number=2) == (None, None, None, "No Data")
    assert month(key="2014-Q2-revised-2015-05-01", code="0C3", number=2) == (
        None,
        None,
        None,
        "-",
    )
    assert month(key="2014-Q3", code="0B2", number=0)[3] == "Nil return"
    assert month(key="2014-Q4", code="0B2", number=1)[3] == "Nil Return"
    assert month(key="2014-Q4", code="0C3", number=2)[3] == "N/A"
    assert month(key="2014-Q4", code="0E5F6", number=0)[3] == "-"
    for key in every:
        built = collected(asset=BEFORE_2015, key=key, raw=every[key])
        marked = built.filter(pl.col("marked_as").is_not_null())
        given = built.filter(pl.col("marked_as").is_null())
        assert marked.select(columns[:3]).null_count().row(0) == (marked.height,) * 3
        assert given.select(columns[:3]).null_count().row(0) == (0, 0, 0), key


def test_the_vte_listing_before_2015_offers_each_csv_of_2014_15() -> None:
    # Each first file and each revision linked as a CSV, however its link
    # writes the quarter, the first quarter's two revisions under headings of
    # their own; passed over: the workbooks, the monthly files, a link of no
    # text, and the third quarter's revision, which the source says it passes
    # over
    offers = _offers(asset=BEFORE_2015, text=_listing(asset=BEFORE_2015))

    july, year = f"{UPLOADS}/2014/07/VTE-Risk-Assessment", f"{UPLOADS}/2014/09"
    file = f"{year}/VTE-Risk-Assessment-Quarter"
    assert offers == {
        "2014-Q2": f"{july}-Q1-2014-15-Data-CSV51KB-fixture.csv",
        "2014-Q2-revised-2015-05-01": (
            f"{year}/VTE-Risk-Assessment-Q1-2014-15-May-Revisions-CSV-49KB-fixture.csv"
        ),
        "2014-Q2-revised-2015-12-04": f"{file}-1-2014-15-Revised-CSV51KB-fixture.csv",
        "2014-Q3": f"{file}-2-2014-15-CSV-50KB-fixture.csv",
        "2014-Q3-revised-2015-12-04": f"{file}-2-2014-15-Revised-CSV-46KB-fixture.csv",
        "2014-Q4": f"{file}-3-2014-15-CSV-47KB1-fixture.csv",
        "2015-Q1": f"{file}-4-2014-15-CSV-48KB-fixture.csv",
        "2015-Q1-revised-2015-12-04": f"{file}-4-2014-15-Revised-CSV-48KB-fixture.csv",
    }


def test_each_vte_revision_before_2015_says_the_last_day_its_heading_gives() -> None:
    # As originally revised 1 May 2015, and then 4th December 2015, over the
    # second quarter's, and revised 1 May 2015 over the first's of that month
    revised = {
        key: set(collected(asset=BEFORE_2015, key=key, raw=raw)["revised_on"])
        for key, raw in fixtures(asset=BEFORE_2015).items()
        if "revised" in key
    }

    assert revised == {
        "2014-Q2-revised-2015-05-01": {date(2015, 5, 1)},
        "2014-Q2-revised-2015-12-04": {date(2015, 12, 4)},
        "2014-Q3-revised-2015-12-04": {date(2015, 12, 4)},
        "2015-Q1-revised-2015-12-04": {date(2015, 12, 4)},
    }


def test_the_vte_revision_passed_over_must_still_be_linked() -> None:
    # So the declaration names no revision the page no longer links, or
    # dates otherwise, and its file linked under another key is seen
    text = _listing(asset=BEFORE_2015)
    unlinked = text.replace("Quarter-3-2014-15-Revised (CSV, 49KB)", "")

    with pytest.raises(FetchError) as raised:
        _offers(asset=BEFORE_2015, text=unlinked)

    assert "links to no revision 2014-Q4-revised-2015-12-04, which its source" in (
        str(raised.value)
    )


def test_a_file_linked_anew_under_the_vte_revision_passed_over_is_read() -> None:
    # As a corrected file would be, put up under the same heading: the
    # listing fails rather than pass it over as the file it replaces
    passed = "VTE-Risk-Assessment-Quarter-3-2014-15-Revised-CSV-49KB"
    text = _listing(asset=BEFORE_2015)
    anew = text.replace(f"{passed}.csv", f"{passed}-corrected.csv")

    with pytest.raises(FetchError) as raised:
        _offers(asset=BEFORE_2015, text=anew)

    assert f"{passed}-corrected.csv for 2014-Q4-revised-2015-12-04, not" in (
        str(raised.value)
    )


# The workbook of 2011-12's second quarter, its sections as its sheet labels
# them, as 2010-11's label theirs, and the file it is served as
WORKBOOK_SECTIONS = {"NHS acute providers(1)", "PCT Providers(1)", "IS Providers(1)"}
WORKBOOK_KEY = "2011-Q3"
WORKBOOKS = [BEFORE_2011, BEFORE_2012]


@pytest.mark.parametrize("asset", WORKBOOKS)
def test_the_vte_workbooks_hold_no_real_provider(asset: str) -> None:
    built = every_key(asset=asset)

    assert all(code.startswith(FAKE_CODE) for code in built["org_code"])
    assert all(FAKE_NAME in name for name in built["org_name"])


@pytest.mark.parametrize("asset", WORKBOOKS)
def test_each_vte_workbook_is_served_as_an_xls_workbook(
    tmp_path: Path, asset: str
) -> None:
    for key, raw in fixtures(asset=asset).items():
        into = tmp_path / key
        into.mkdir()
        written = served(raw=raw, into=into)

        assert open_workbook(data=written.read_bytes()).format == WorkbookFormat.XLS


def test_the_vte_workbook_before_2012_gives_a_row_for_each_provider_and_month() -> None:
    # In each section as the sheet labels it, of the months its headings
    # name, though the independent providers' quarter is headed Q1 2011-12
    built = collected(
        asset=BEFORE_2012,
        key=WORKBOOK_KEY,
        raw=fixtures(asset=BEFORE_2012)[WORKBOOK_KEY],
    )
    months = {date(2011, 7, 1), date(2011, 8, 1), date(2011, 9, 1)}

    assert set(built["org_type"]) == WORKBOOK_SECTIONS
    assert set(built["month"]) == months
    assert built.height == built["org_code"].n_unique() * len(months)
    assert set(built["quarter"]) == {date(2011, 7, 1)}
    assert set(built["revised_on"]) == {None}


def test_a_vte_figure_before_2012_is_read_as_its_sheet_holds_it() -> None:
    # A share of one as the cell holds it, the PCT provider's to three places,
    # a count worked out from a share with its fraction, and a month marked
    # in place of its figures, the mark merged over their cells, kept
    built = collected(
        asset=BEFORE_2012,
        key=WORKBOOK_KEY,
        raw=fixtures(asset=BEFORE_2012)[WORKBOOK_KEY],
    )
    columns = ["assessed_admissions", "total_admissions", "assessed_share", "marked_as"]

    def month(*, code: str, number: int) -> tuple[object, ...]:
        rows = built.filter(pl.col("org_code") == code).sort("month")
        return rows.select(columns).row(number)

    assert month(code="0A1", number=0) == (9_243.0, 11_133, 0.8302344381568311, None)
    assert month(code="0P1", number=0)[2:] == (0.921, None)
    later = "***provider submitted data for later months"
    assert month(code="0N2", number=0) == (None, None, None, later)
    assert month(code="0N2", number=2) == (116.45, 137, 0.85, None)
    assert month(code="0N3", number=1)[3] == "**provider did not submit data return"
    assert month(code="0N4", number=0)[3] == "*nil return"
    marked = built.filter(pl.col("marked_as").is_not_null())
    given = built.filter(pl.col("marked_as").is_null())
    assert marked.select(columns[:3]).null_count().row(0) == (marked.height,) * 3
    assert given.select(columns[:3]).null_count().row(0) == (0, 0, 0)


def test_the_vte_listing_before_2012_offers_the_one_workbook_it_reads() -> None:
    # The quarters before it, linked alike, are before the start, and the
    # commentaries and 2011-12's third and fourth quarters, linked as CSVs and
    # workbooks named otherwise, are passed over
    offers = _offers(asset=BEFORE_2012, text=_listing(asset=BEFORE_2012))

    assert offers == {
        WORKBOOK_KEY: f"{UPLOADS}/2014/04/dh_132478-VTE-Q2-2011-12-fixture.xls"
    }


@pytest.mark.parametrize(
    ("asset", "quarter"), [(BEFORE_2012, "Q2 2011-12"), (BEFORE_2011, "Q3 2010-11")]
)
def test_a_vte_workbooks_revision_linked_later_fails_the_listing(
    asset: str, quarter: str
) -> None:
    # As the page heads its quarters in bold text, not in headings, a revision
    # says no day it was revised, rather than being dated by the page
    text = _listing(asset=asset)
    link = f"VTE data {quarter}</a>"
    uploaded = f"VTE-{quarter.replace(' ', '-')}-revised-fixture.xls"
    revised = (
        f'{link}<br />\\n<a href=\\"{UPLOADS}/2014/04/{uploaded}\\">VTE data'
        f" {quarter} revised</a>"
    )

    with pytest.raises(FetchError) as raised:
        _offers(asset=asset, text=text.replace(link, revised))

    assert (
        f"{uploaded}, under a heading that does not say once the day it was"
        " revised, which dates it: ''"
    ) in str(raised.value)


def test_each_vte_workbook_before_2011_gives_a_row_a_provider_and_month() -> None:
    # In each section as the sheet labels it, of the months of its key's
    # quarter, each named alone and dated by it, so those of 2010-11's fourth
    # quarter are of 2011
    for key, raw in fixtures(asset=BEFORE_2011).items():
        built = collected(asset=BEFORE_2011, key=key, raw=raw)
        first = publication_of(key=key).first_day
        months = {
            date(first.year, first.month + each, 1)
            for each in range(MONTHS // QUARTERS)
        }

        assert set(built["org_type"]) == WORKBOOK_SECTIONS, key
        assert set(built["month"]) == months, key
        assert built.height == built["org_code"].n_unique() * len(months), key
        assert set(built["quarter"]) == {first}, key
        assert set(built["revised_on"]) == {None}, key
    assert set(fixtures(asset=BEFORE_2011)) == {"2010-Q3", "2010-Q4", "2011-Q1"}


def test_a_vte_figure_before_2011_is_read_as_its_sheet_holds_it() -> None:
    # A share of one as the cell holds it, a name with the note the sheet
    # defines nowhere after it, a provider assessing none of its admissions,
    # and a month marked in place of its figures, the mark merged over their
    # cells, kept
    key = "2010-Q3"
    built = collected(asset=BEFORE_2011, key=key, raw=fixtures(asset=BEFORE_2011)[key])
    columns = ["assessed_admissions", "total_admissions", "assessed_share", "marked_as"]

    def month(*, code: str, number: int) -> tuple[object, ...]:
        rows = built.filter(pl.col("org_code") == code).sort("month")
        return rows.select(columns).row(number)

    north = built.filter(pl.col("org_code") == "0A1")
    assert set(north["org_name"]) == {"FIXTURE NORTH HOSPITALS NHS TRUST(10)"}
    assert month(code="0A1", number=0) == (2_725, 5_230, 0.5210325047801148, None)
    assert month(code="0A8", number=0) == (0, 6_718, 0.0, None)
    nil, none_returned = "Nil return*", "Provider did not submit data return**"
    assert {month(code="0A3", number=each) for each in range(3)} == {
        (None, None, None, nil)
    }
    assert month(code="0A5", number=0) == (None, None, None, none_returned)
    assert month(code="0A6", number=1)[3] == nil
    marked = built.filter(pl.col("marked_as").is_not_null())
    given = built.filter(pl.col("marked_as").is_null())
    assert marked.select(columns[:3]).null_count().row(0) == (marked.height,) * 3
    assert given.select(columns[:3]).null_count().row(0) == (0, 0, 0)


def test_the_vte_listing_before_2011_offers_2010_11s_three_workbooks() -> None:
    # 2011-12's quarters, linked alike but laid out otherwise, and the
    # commentaries and the CSVs of 2011-12's third and fourth, are passed over
    offers = _offers(asset=BEFORE_2011, text=_listing(asset=BEFORE_2011))

    assert offers == {
        "2010-Q3": f"{UPLOADS}/2014/04/dh_122318-VTE-Q2-2010-11-fixture.xls",
        "2010-Q4": f"{UPLOADS}/2014/04/dh_124839-VTE-Q3-2010-11-fixture.xls",
        "2011-Q1": f"{UPLOADS}/2014/04/dh_127306-VTE-Q4-2010-11-fixture.xls",
    }


def _invented(*, text: str) -> bool:
    return (
        text in ENGLAND_IN_SERIES
        or text.startswith(FAKE_CODE)
        or FAKE_NAME in text.upper()
    )


@pytest.mark.parametrize("asset", [*NEWEST_TEXT])
def test_the_series_hold_no_real_rows(asset: str) -> None:
    built = every_key(asset=asset)

    for name in NAMING[asset]:
        assert all(_invented(text=each) for each in built[name]), name


def test_the_specialist_advice_tables_alone_of_nhs_englands_repeat_keys() -> None:
    nhs_england = sorted(path.stem for path in DATASETS.glob("nhs_england.*.toml"))

    assert [
        asset for asset in nhs_england if declared_table(asset=asset).repeats_keys
    ] == sorted(ADVICE)


@pytest.mark.parametrize("asset", ADVICE)
def test_a_key_given_on_two_rows_that_differ_keeps_both(asset: str) -> None:
    # As each file gives one in September 2026: a single request, first of the
    # organisation's rows, then the key's row in its month's place, of its
    # count. Both are kept and numbered in the file's order, as NHS England's
    # own totals count both
    built = every_key(asset=asset)
    key = declared_table(asset=asset).primary_key
    again = built.filter(pl.col(REPEAT) > 1)
    both = built.join(again.select(key), on=key, how="semi").sort(REPEAT)
    first, second = both["requests"].to_list()

    assert again.height == 1
    assert both[REPEAT].to_list() == [1, 2]
    assert first == 1 < second


def test_the_dashboards_file_begins_with_a_byte_order_mark_as_the_sources() -> None:
    # Which the build drops, so the first column is read by its name
    raw = fixtures(asset=DASHBOARD)[ALL_KEY]

    assert raw.read_bytes().startswith(BOM.encode())
    assert every_key(asset=DASHBOARD)["month_end"].null_count() == 0


def _linked(*, text: str, url: str) -> str:
    # The html of the link to a file, as the listing writes it in JSON
    start = text.index(f'<a href=\\"{url}\\"')
    return text[start : text.index("</a>", start) + len("</a>")]


@pytest.mark.parametrize("asset", SERIES)
def test_the_listing_offers_the_one_key_at_the_series_newest_file(asset: str) -> None:
    # Not the series' spreadsheets or files of text, the files of other series
    # beside it, its specifications, the old series or the weeks before
    assert _offers(asset=asset, text=_listing(asset=asset)) == {ALL_KEY: NEWEST[asset]}


@pytest.mark.parametrize("asset", SERIES)
def test_a_new_upload_is_found_at_its_new_url(asset: str) -> None:
    # Uploaded the next month, under a name of its own, its link replacing
    # the last, so the key moves to the new file with no change to code or
    # config
    text = _listing(asset=asset)
    later = NEWEST[asset].replace("-fixture.", "-v2-fixture.")

    assert _offers(asset=asset, text=text.replace(NEWEST[asset], later, 1)) == {
        ALL_KEY: later
    }


def test_an_older_upload_left_beside_the_newest_is_passed_over() -> None:
    # A name of a period reads the latest month its links run to
    text = _listing(asset=SYSTEM)
    link = _linked(text=text, url=NEWEST[SYSTEM])
    older = link.replace("Nov-2026", "Oct-2026").replace("to November", "to October")

    offers = _offers(asset=SYSTEM, text=text.replace(link, f"{older}{link}", 1))

    assert offers == {ALL_KEY: NEWEST[SYSTEM]}


@pytest.mark.parametrize("asset", UNDATED)
def test_a_second_file_under_a_name_of_no_period_fails_the_listing(
    asset: str,
) -> None:
    # Which is the series' file is not for a run to guess
    text = _listing(asset=asset)
    link = _linked(text=text, url=NEWEST[asset])
    second = link.replace("-fixture.", "-1-fixture.")

    with pytest.raises(FetchError) as raised:
        _offers(asset=asset, text=text.replace(link, f"{link}{second}", 1))

    assert "links to more than one file that may be the newest" in str(raised.value)


@pytest.mark.parametrize("asset", [*NEWEST_TEXT, *UNDATED_WORKBOOKS])
def test_a_series_no_longer_linked_as_its_kind_of_file_fails_the_listing(
    asset: str,
) -> None:
    # As when the page offers the series as a PDF alone; not a vaccination,
    # whose page links to the weeks before too, the latest of which it offers
    keys = declaration(asset=asset).keys
    assert isinstance(keys, NewestKeys)
    suffix = keys.listing.suffix
    text = _listing(asset=asset)
    other = NEWEST[asset].replace(suffix, ".pdf")

    with pytest.raises(FetchError) as raised:
        _offers(asset=asset, text=text.replace(NEWEST[asset], other, 1))

    assert f"links to no {suffix} file named as" in str(raised.value)


@pytest.mark.parametrize("asset", SERIES)
def test_a_series_page_laid_out_otherwise_fails_the_listing(asset: str) -> None:
    pages = json.loads(_listing(asset=asset))
    pages[0]["content"] = pages[0]["content"]["rendered"]

    with pytest.raises(FetchError) as raised:
        _offers(asset=asset, text=json.dumps(pages))

    assert "answered with a page without its link and the html of its content" in (
        str(raised.value)
    )


def test_the_months_mixed_sex_accommodation_was_not_collected_are_null() -> None:
    # From March 2020 to September 2021, when the collection was suspended,
    # written N/A; the year and the month are still given
    built = every_key(asset=TIME_SERIES)
    suspended = built.filter(built["breaches"].is_null())

    assert suspended.select("year", "month").rows() == [
        ("2019/20", "March"),
        ("2020/21", "April"),
        ("2021/22", "September"),
    ]
    assert suspended["finished_consultant_episodes"].is_null().all()
    assert suspended["breach_rate"].is_null().all()


def test_where_those_discharged_went_is_null_before_it_was_asked() -> None:
    # The collection asked it from 29 July 2024, when it became the
    # Intermediate Care Data Collection, and writes - on each day before
    built = every_key(asset=INTERMEDIATE)
    asked = built["date"] >= date(2024, 7, 29)
    where = [
        name
        for name in built.columns
        if name.startswith("pathway_") or name in {"admitted_to_acute_hospital", "died"}
    ]

    assert built.filter(~asked).height
    assert built.filter(asked).height
    for name in where:
        assert built.filter(~asked)[name].is_null().all(), name
        assert built.filter(asked)[name].null_count() == 0, name


@pytest.mark.parametrize("asset", VACCINATIONS)
def test_a_new_weeks_file_linked_above_the_last_is_the_newest(asset: str) -> None:
    # The season to date a week longer, under a name of its own, the week
    # before still linked below it
    text = _listing(asset=asset)
    link = _linked(text=text, url=NEWEST[asset])
    week = link.replace("24-December", "31-December").replace(
        "24 December", "31 December"
    )

    offers = _offers(asset=asset, text=text.replace(link, f"{week}<br />\\n{link}", 1))

    assert offers == {ALL_KEY: NEWEST[asset].replace("24-December", "31-December")}


def test_a_flu_season_moved_to_the_archive_keeps_its_newest_file() -> None:
    # As at a season's end; the work area's page links to a file of 2022 too,
    # which, read alone, it would offer, so the archive is read with it
    text = _listing(asset=FLU)
    season = [_linked(text=text, url=url) for url in (NEWEST[FLU], FLU_WEEK_BEFORE)]
    archived = _linked(text=text, url=FLU_ARCHIVED)
    for link in season:
        text = text.replace(link, "", 1)
    moved = text.replace(archived, "".join([*season, archived]), 1)
    archive, page = json.loads(moved)

    assert archive["link"].endswith("-archive-weekly-and-monthly-publications/")
    assert _offers(asset=FLU, text=moved) == {ALL_KEY: NEWEST[FLU]}
    assert _offers(asset=FLU, text=json.dumps([page])) == {ALL_KEY: FLU_OF_2022}

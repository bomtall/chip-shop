import json
from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.clean.error import CleanError
from fryer.clean.sheet_table import read_sheet_table
from fryer.core.clock import FrozenClock
from fryer.core.declaration import RAW_PREFIX, DiscoveredKeys, PageListing
from fryer.core.graph import load_graph
from fryer.core.keys import expected_keys
from fryer.core.period import MONTHS, QUARTERS, Step, first_day, key_of, period_on
from fryer.core.sheet_layout import layout_of
from fryer.fetch.errors import FetchError
from fryer.fetch.wordpress_pages import children_asked, lists_parents, pages_asked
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
# The referral to treatment measures, each by how its file's name starts
RTT = {
    INCOMPLETE: "Incomplete-Provider",
    ADMITTED: "Admitted-Provider",
    "nhs_england.rtt_non_admitted_pathways": "NonAdmitted-Provider",
    "nhs_england.rtt_new_periods": "New-Periods-Provider",
}
# The month of 2023 each measure's listing starts in: every file of April
# 2023 is an XLS workbook, and admitted pathways' of May 2023 too
RTT_FIRST_MONTHS = {**dict.fromkeys(RTT, 5), ADMITTED: 6}
# Months of the incomplete pathways fixture before and after March 2025,
# when the share waiting over 52 weeks was added
BEFORE, AFTER = "2025-02", "2026-10"
PROVIDERS = "nhs_england.virtual_wards_by_provider"
VIRTUAL_WARDS = [PROVIDERS, "nhs_england.virtual_wards_by_icb"]
WORKBOOKS = [*RTT, *VIRTUAL_WARDS]
# England's row of the virtual ward workbooks, its region and codes -
ENGLANDS = {"-", "ENGLAND*", "England"}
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
# The sources of CSV files, each by how its files end a line
LINE_ENDINGS = {AE: "\r\n", CANCELLED: "\r\n", VTE: "\n"}


def _listing(*, asset: str) -> str:
    return (EXAMPLES / asset / LISTING).read_text(encoding="utf-8")


def _offers(*, asset: str, text: str) -> dict[Key, str]:
    declared = declaration(asset=asset)
    assert declared.source is not None
    assert isinstance(declared.keys, DiscoveredKeys)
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
    table = declared_table(asset=asset)
    for raw in fixtures(asset=asset).values():
        header = raw.read_bytes().decode("utf-8").partition(ending)[0]
        assert header.replace('"', "").split(",") == list(table.source_names().values())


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


@pytest.mark.parametrize("asset", [*WORKBOOKS, *BELOW_TOTALS])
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


@pytest.mark.parametrize("asset", [*WORKBOOKS, *BELOW_TOTALS, WAITING_LISTS])
def test_each_workbook_is_headed_as_the_source_is(tmp_path: Path, asset: str) -> None:
    # A cell to each column the key's file has, in the declared order, each by
    # one of the names its column is read by, as some releases head a column
    # otherwise and some have a column others do not
    table = declared_table(asset=asset)
    for key, heading in _headings(asset=asset, into=tmp_path).items():
        names = [
            each
            for name, each in table.read_names().items()
            if table.columns[name].held_in(key=key)
        ]
        assert len(heading) == len(names), heading
        assert all(cell in each for cell, each in zip(heading, names, strict=True)), (
            heading
        )


@pytest.mark.parametrize(("asset", "file"), RTT.items())
def test_each_rtt_listing_offers_its_own_measures_months_from_its_start(
    asset: str, file: str
) -> None:
    # Not the other measures' files of the same months, the commissioners', the
    # zips of CSV files, the XLS workbooks or March 2023's, before the start
    offers = _offers(asset=asset, text=_listing(asset=asset))

    assert set(offers) == _months(
        first=_Month(year=2023, month=RTT_FIRST_MONTHS[asset]),
        last=_Month(year=2026, month=10),
    )
    assert all(f"/{file}-" in url for url in offers.values())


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
# The RTT measures' listing, and both virtual ward tables' listing and workbooks
COPIES = [
    *(_Copy(asset=asset, of=FIRST_RTT, part=LISTING) for asset in OTHER_RTT),
    *(
        _Copy(asset=VIRTUAL_WARDS[1], of=PROVIDERS, part=part)
        for part in (LISTING, RAW)
    ),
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
    for name in ("org_name", "icb_name", "region"):
        assert all(FAKE_NAME in each for each in built[name]), name


def test_each_vte_key_holds_the_months_of_its_quarter() -> None:
    for key, raw in fixtures(asset=VTE).items():
        first = first_day(step=Step.QUARTER, key=key)
        months = collected(asset=VTE, key=key, raw=raw)["month"]

        assert set(months) == {
            date(first.year, first.month + each, 1)
            for each in range(MONTHS // QUARTERS)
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
        f"{pages}?parent=31,32&_fields=link,content&per_page=100"
    )


def test_the_vte_listing_offers_the_quarters_of_2026_27() -> None:
    # Each quarter before was republished on a page of its own, beside the
    # one it supersedes, and is passed over
    offers = _offers(asset=VTE, text=_listing(asset=VTE))

    file = "VTE-Risk-Assessment-2026-27-Quarter"
    assert offers == {
        "2026-Q2": f"{UPLOADS}/2026/08/{file}-1-fixture.csv",
        "2026-Q3": f"{UPLOADS}/2026/12/{file}-2-fixture.csv",
    }


def _vte_page(*, quarter: int, folder: str, text: str) -> dict[str, object]:
    # A quarter's page of 2026-27, laid out as the fixture's others
    pages = json.loads(_listing(asset=VTE))
    page = pages[0]
    file = f"VTE-Risk-Assessment-2026-27-Quarter-{quarter}-fixture.csv"
    html = page["content"]["rendered"]
    html = html.replace(
        "2026/12/VTE-Risk-Assessment-2026-27-Quarter-2-fixture.csv", f"{folder}/{file}"
    )
    html = html.replace("VTE risk assessment 2026-27: Quarter 2 (CSV, 133KB)", text)
    return {"link": page["link"], "content": {"rendered": html}}


def test_a_new_quarters_page_is_a_new_key() -> None:
    pages = json.loads(_listing(asset=VTE))
    third = _vte_page(
        quarter=3,
        folder="2027/03",
        text="VTE risk assessment 2026-27: Quarter 3 (CSV, 140KB)",
    )

    offers = _offers(asset=VTE, text=json.dumps([third, *pages]))

    assert list(offers) == ["2026-Q2", "2026-Q3", "2026-Q4"]


def test_a_quarter_from_the_start_republished_beside_its_first_fails() -> None:
    # As NHS England revises the two newest quarters each six months: which
    # file is the quarter's is not for a run to choose
    pages = json.loads(_listing(asset=VTE))
    revised = _vte_page(
        quarter=1,
        folder="2027/02",
        text="VTE risk assessment 2026-27: Quarter 1 (revised 2027-02-11) (CSV, 150KB)",
    )

    with pytest.raises(FetchError) as raised:
        _offers(asset=VTE, text=json.dumps([revised, *pages]))

    assert "links to more than one file for 2026-Q2" in str(raised.value)

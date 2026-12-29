import json

import pytest

from fryer.core.declaration import NewestKeys
from fryer.core.keys import ALL_KEY
from fryer.fetch.errors import FetchError
from fryer.fetch.listing import offered as listing_offers
from tests.examples.golden import (
    EXAMPLES,
    LISTING,
    declaration,
    declared_table,
    every_key,
    fixtures,
)

# NHS England's series published whole, each upload at a new url, each one
# key found by the newest file its work area's page links to
SYSTEM = "nhs_england.ambulance_system_indicators"
OUTCOMES = "nhs_england.ambulance_clinical_outcomes"
CONTINUING = "nhs_england.continuing_healthcare"
FOLLOW_UP = "nhs_england.patient_initiated_follow_up"
DASHBOARD = "nhs_england.rtt_dashboard_by_provider"
UPLOADS = "https://www.england.nhs.uk/statistics/wp-content/uploads/sites/2"
# Each series' file as its example's listing links to it
NEWEST = {
    SYSTEM: f"{UPLOADS}/2026/12/AmbSYS-to-Nov-2026-fixture.csv",
    OUTCOMES: f"{UPLOADS}/2026/12/AmbCO-until-2026-July-fixture.csv",
    CONTINUING: (
        f"{UPLOADS}/2026/11/CHC-and-FNC-Data-File-Q1-2017-18-to-Q2-2026-27-fixture.csv"
    ),
    FOLLOW_UP: (
        f"{UPLOADS}/2026/12/PIFU-Activity-by-month-and-provider-data-extract-fixture.csv"
    ),
    DASHBOARD: f"{UPLOADS}/2026/12/20261110_Apr23_to_Oct26_input_provider-fixture.csv",
}
SERIES = list(NEWEST)
# The series whose names say no period, so a second file so named is refused
UNDATED = [CONTINUING, FOLLOW_UP, DASHBOARD]
# No ODS code starts with a digit, and no organisation's name holds FIXTURE,
# so no fixture row can be a real organisation's; England's codes are the
# source's own
FAKE_CODE = "0"
FAKE_NAME = "FIXTURE"
ENGLAND = {"Eng", "E1", "England"}
# The columns that name an organisation, by its code or its name; a region's
# row of the ambulance series names its region by name where a service's row
# gives its region's code
NAMING = {
    SYSTEM: ["region", "org_code", "org_name"],
    OUTCOMES: ["region", "org_code", "org_name"],
    CONTINUING: ["organisation_code", "organisation_name"],
    FOLLOW_UP: ["provider_code", "provider_name", "region_name", "region_code"],
    DASHBOARD: ["provider_code"],
}
BOM = "\ufeff"


def _listing(*, asset: str) -> str:
    return (EXAMPLES / asset / LISTING).read_text(encoding="utf-8")


def _offers(*, asset: str, text: str) -> dict[str, str]:
    declared = declaration(asset=asset)
    assert declared.source is not None
    assert isinstance(declared.keys, NewestKeys)
    return listing_offers(text=text, source=declared.source, keys=declared.keys)


def _refused(*, asset: str, text: str) -> str:
    with pytest.raises(FetchError) as raised:
        _offers(asset=asset, text=text)
    return str(raised.value)


def _linked(*, text: str, url: str) -> str:
    # The html of the link to a file, as the listing writes it in JSON
    start = text.index(f'<a href=\\"{url}\\"')
    return text[start : text.index("</a>", start) + len("</a>")]


def _invented(*, text: str) -> bool:
    return text in ENGLAND or text.startswith(FAKE_CODE) or FAKE_NAME in text.upper()


@pytest.mark.parametrize("asset", SERIES)
def test_the_fixture_has_no_real_rows(asset: str) -> None:
    built = every_key(asset=asset)

    for name in NAMING[asset]:
        assert all(_invented(text=each) for each in built[name]), name


@pytest.mark.parametrize("asset", SERIES)
def test_the_fixture_is_headed_as_the_source_is(asset: str) -> None:
    table = declared_table(asset=asset)
    raw = fixtures(asset=asset)[ALL_KEY]
    header = raw.read_bytes().decode("utf-8").partition("\r\n")[0]

    assert header.removeprefix(BOM).split(",") == list(table.source_names().values())


def test_the_dashboards_file_begins_with_a_byte_order_mark_as_the_sources() -> None:
    # Which the build drops, so the first column is read by its name
    raw = fixtures(asset=DASHBOARD)[ALL_KEY]

    assert raw.read_bytes().startswith(BOM.encode())
    assert every_key(asset=DASHBOARD)["month_end"].null_count() == 0


@pytest.mark.parametrize("asset", SERIES)
def test_the_listing_offers_the_one_key_at_the_series_newest_file(asset: str) -> None:
    # Not the series' spreadsheets, the files of other series beside it, its
    # specifications or the old series
    assert _offers(asset=asset, text=_listing(asset=asset)) == {ALL_KEY: NEWEST[asset]}


def test_both_ambulance_series_are_read_from_one_page() -> None:
    # An example reads its fixture from its own folder alone, so each holds a
    # copy of the page, held alike, so one edited alone fails here
    assert _listing(asset=SYSTEM) == _listing(asset=OUTCOMES)


@pytest.mark.parametrize("asset", SERIES)
def test_a_new_upload_is_found_at_its_new_url(asset: str) -> None:
    # Uploaded the next month, under a name of its own, its link replacing
    # the last, so the key moves to the new file with no change to code or
    # config
    text = _listing(asset=asset)
    later = NEWEST[asset].replace("-fixture.csv", "-v2-fixture.csv")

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
    second = link.replace("-fixture.csv", "-1-fixture.csv")

    assert "links to more than one file that may be the newest" in _refused(
        asset=asset, text=text.replace(link, f"{link}{second}", 1)
    )


@pytest.mark.parametrize("asset", SERIES)
def test_a_series_no_longer_linked_as_a_file_of_text_fails_the_listing(
    asset: str,
) -> None:
    # As when the page offers the series as a spreadsheet alone
    text = _listing(asset=asset)
    spreadsheet = NEWEST[asset].replace(".csv", ".xlsx")

    assert "links to no .csv file named as" in _refused(
        asset=asset, text=text.replace(NEWEST[asset], spreadsheet, 1)
    )


@pytest.mark.parametrize("asset", SERIES)
def test_a_page_laid_out_otherwise_fails_the_listing(asset: str) -> None:
    pages = json.loads(_listing(asset=asset))
    pages[0]["content"] = pages[0]["content"]["rendered"]

    assert "answered with a page without its link and the html of its content" in (
        _refused(asset=asset, text=json.dumps(pages))
    )

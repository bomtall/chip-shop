import json

import pytest

from fryer.core.declaration import NewestListing
from fryer.fetch.errors import FetchError
from fryer.fetch.wordpress_newest import newest_file

PAGES = "https://www.example.org/wp-json/wp/v2/pages?include=7"
# As a run asks for them, every page at once, which an answer not laid out as
# pages names
ASKED = f"{PAGES}&per_page=100"
SITE = "https://www.example.org/statistics"
FILES = f"{SITE}/uploads"


def _listing(*names: str) -> NewestListing:
    return NewestListing(
        kind="wordpress_newest",
        url=PAGES,
        media_type="application/json",
        names=names,
        suffix=".csv",
    )


# A week's file of a season so far, as vaccinations are, each linked beside
# the weeks before it
WEEKLY = _listing("Weekly sales %d %B %Y", "Sales for the week to %d %B %Y")
# One file of every month so far, under a name that names no period
EXTRACT = _listing("Sales by month data extract")


def _link(*, name: str, text: str) -> str:
    return f'<li><a href="{FILES}/{name}">{text}</a></li>'


def _answer(*links: str, link: str = f"{SITE}/sales/") -> str:
    html = f"<h3>Files</h3>\n<ul>{''.join(links)}</ul>"
    return json.dumps([{"link": link, "content": {"rendered": html}}])


def _newest(*, text: str, listing: NewestListing) -> str:
    return newest_file(text=text, listing=listing, asked=ASKED)


def _refused(*, text: str, listing: NewestListing) -> str:
    with pytest.raises(FetchError) as raised:
        _newest(text=text, listing=listing)
    return str(raised.value)


FIRST = _link(name="w-1-x1.csv", text="Weekly sales 4 December 2025 (CSV, 9KB)")
SECOND = _link(name="w-2-y2.csv", text="Weekly sales 11 December 2025 (CSV, 9KB)")
# Uploaded under a name of its own, whose letters tell nothing of its order
THIRD = _link(name="w-3-a0.csv", text="Sales for the week to 18 December 2025")


def test_the_newest_file_is_the_one_whose_link_names_the_latest_period() -> None:
    # In whichever order the page links to them, and by any of the names
    text = _answer(SECOND, THIRD, FIRST)

    assert _newest(text=text, listing=WEEKLY) == f"{FILES}/w-3-a0.csv"


def test_a_name_of_no_period_reads_the_one_link_it_starts() -> None:
    text = _answer(
        _link(name="extract.csv", text="Sales by month data extract (CSV, 1MB)"),
        _link(name="by-area.csv", text="Sales by month and area data extract"),
    )

    assert _newest(text=text, listing=EXTRACT) == f"{FILES}/extract.csv"


@pytest.mark.parametrize(
    ("name", "text"),
    [
        ("w-4.xlsx", "Weekly sales 25 December 2025 (XLSX, 21KB)"),
        ("w-4-summary.csv", "Summary of weekly sales 25 December 2025 (CSV)"),
        ("w-4.csv.zip", "Weekly sales 25 December 2025 (ZIP)"),
        ("w-4-staff.csv", "Weekly sales for staff 25 December 2025 (CSV)"),
    ],
    ids=["a spreadsheet", "another file", "a zip", "another series"],
)
def test_a_link_named_or_typed_otherwise_is_passed_over(name: str, text: str) -> None:
    answer = _answer(_link(name=name, text=text), SECOND, FIRST)

    assert _newest(text=answer, listing=WEEKLY) == f"{FILES}/w-2-y2.csv"


def test_one_file_linked_twice_is_one_file() -> None:
    text = _answer(
        _link(name="extract.csv", text="Sales by month data extract"),
        _link(name="extract.csv", text="Sales by month data extract (CSV)"),
    )

    assert _newest(text=text, listing=EXTRACT) == f"{FILES}/extract.csv"


def test_a_relative_link_is_read_from_its_page() -> None:
    link = '<a href="../uploads/extract.csv">Sales by month data extract</a>'

    assert _newest(text=_answer(link), listing=EXTRACT) == f"{FILES}/extract.csv"


def test_two_files_under_a_name_of_no_period_are_refused() -> None:
    # Which is the series' file is not for a run to guess, as when an older
    # upload is left linked beside the newest
    text = _answer(
        _link(name="extract-1.csv", text="Sales by month data extract"),
        _link(name="extract-2.csv", text="Sales by month data extract (revised)"),
    )

    assert (
        f"{PAGES} links to more than one file that may be the newest:"
        f" {FILES}/extract-1.csv and {FILES}/extract-2.csv"
    ) in _refused(text=text, listing=EXTRACT)


def test_two_files_of_the_latest_period_are_refused() -> None:
    # As when a page names one week's file as another's
    copied = _link(name="w-2-v2.csv", text="Weekly sales 11 December 2025 (CSV)")
    text = _answer(copied, SECOND, FIRST)

    assert (
        f"links to more than one file that may be the newest: {FILES}/w-2-v2.csv"
        f" and {FILES}/w-2-y2.csv"
    ) in _refused(text=text, listing=WEEKLY)


def test_pages_that_link_to_no_file_so_named_are_refused() -> None:
    # As when the series is renamed, or its file turned into a spreadsheet
    text = _answer(
        _link(name="w-4.xlsx", text="Weekly sales 25 December 2025 (XLSX)"),
        _link(name="w-4.csv", text="Sales weekly 25 December 2025 (CSV)"),
    )

    assert (
        f"{PAGES} links to no .csv file named as Weekly sales %d %B %Y or Sales for"
        " the week to %d %B %Y"
    ) in _refused(text=text, listing=WEEKLY)


def test_an_answer_that_is_not_pages_is_refused_naming_the_url_asked() -> None:
    # Read as a listing of pages reads it, so refused alike
    assert f"{ASKED} answered with no list of pages" in _refused(
        text=json.dumps({"code": "rest_no_route"}), listing=EXTRACT
    )

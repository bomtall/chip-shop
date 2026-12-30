import json

import pytest

from fryer.core.declaration import PageListing
from fryer.core.period import Step
from fryer.fetch.errors import FetchError
from fryer.fetch.wordpress_publications import publications_offered

PAGES = "https://www.example.org/wp-json/wp/v2/pages?parent=7&_fields=id"
CHILDREN = "https://www.example.org/wp-json/wp/v2/pages?parent=31,32"
SITE = "https://www.example.org/statistics"
FILES = f"{SITE}/uploads"
LISTING = PageListing(
    kind="wordpress_pages",
    url=PAGES,
    media_type="application/json",
    names=("Assessments {financial_year}: Quarter {financial_quarter}",),
    suffix=".csv",
    start="2025-Q2",
)
# When each page was published, in UTC, as WordPress writes it
FIRST_OF_Q1 = "2025-09-11T08:30:04"
FIRST_OF_Q2 = "2025-12-11T09:30:08"
FEBRUARY = "2026-02-12T09:30:05"
AUGUST = "2026-08-13T10:34:47"


def _page(*, quarter: int, file: str, published: str | None) -> dict[str, object]:
    # A page of one quarter of 2025-26, linking to its file
    html = f'<a href="{FILES}/{file}">Assessments 2025-26: Quarter {quarter} (CSV)</a>'
    page: dict[str, object] = {
        "link": f"{SITE}/2025-26/{file}/",
        "content": {"rendered": html},
    }
    return page if published is None else {"date_gmt": published, **page}


def _offered(*pages: object) -> dict[str, str]:
    return publications_offered(
        text=json.dumps(list(pages)), listing=LISTING, step=Step.QUARTER, asked=CHILDREN
    )


def test_a_quarters_first_file_is_keyed_by_the_quarter_and_a_revision_by_its_day() -> (
    None
):
    # In time order, whatever order the pages are answered in: a quarter of
    # two files and a quarter of one
    found = _offered(
        _page(quarter=2, file="q2.csv", published=FIRST_OF_Q2),
        _page(quarter=1, file="q1-revised.csv", published=FEBRUARY),
        _page(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
    )

    assert found == {
        "2025-Q2": f"{FILES}/q1.csv",
        "2025-Q2-revised-2026-02-12": f"{FILES}/q1-revised.csv",
        "2025-Q3": f"{FILES}/q2.csv",
    }
    assert list(found) == sorted(found)


def test_each_revision_of_a_quarter_is_a_key_of_its_own() -> None:
    found = _offered(
        _page(quarter=1, file="q1-august.csv", published=AUGUST),
        _page(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
        _page(quarter=1, file="q1-february.csv", published=FEBRUARY),
    )

    assert found == {
        "2025-Q2": f"{FILES}/q1.csv",
        "2025-Q2-revised-2026-02-12": f"{FILES}/q1-february.csv",
        "2025-Q2-revised-2026-08-13": f"{FILES}/q1-august.csv",
    }


def test_a_revision_keeps_the_key_of_the_file_it_revises() -> None:
    # So a quarter held from before its revision is not fetched again
    before = _offered(_page(quarter=1, file="q1.csv", published=FIRST_OF_Q1))

    after = _offered(
        _page(quarter=1, file="q1-revised.csv", published=FEBRUARY),
        _page(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
    )

    assert before.items() <= after.items()


def test_a_file_linked_again_on_a_later_page_was_published_with_the_first() -> None:
    found = _offered(
        _page(quarter=1, file="q1.csv", published=FEBRUARY),
        _page(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
    )

    assert found == {"2025-Q2": f"{FILES}/q1.csv"}


def test_a_quarter_before_the_start_is_passed_over() -> None:
    html = f'<a href="{FILES}/q4.csv">Assessments 2024-25: Quarter 4 (CSV)</a>'
    old = {
        "date_gmt": FIRST_OF_Q1,
        "link": f"{SITE}/2024-25/q4/",
        "content": {"rendered": html},
    }

    found = _offered(old, _page(quarter=1, file="q1.csv", published=FIRST_OF_Q1))

    assert found == {"2025-Q2": f"{FILES}/q1.csv"}


def test_two_files_of_a_quarter_published_at_once_are_refused() -> None:
    # As two on one page are: neither is the later
    with pytest.raises(FetchError) as raised:
        _offered(
            _page(quarter=1, file="q1.csv", published=FEBRUARY),
            _page(quarter=1, file="q1-copy.csv", published=FEBRUARY),
        )

    assert (
        f"{PAGES} links to more than one file for 2025-Q2, each published at"
        f" 2026-02-12T09:30:05+00:00, so neither is the later: {FILES}/q1.csv and"
        f" {FILES}/q1-copy.csv"
    ) in str(raised.value)


def test_two_revisions_of_a_quarter_published_on_one_day_are_refused() -> None:
    # Their keys would be one
    with pytest.raises(FetchError) as raised:
        _offered(
            _page(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
            _page(quarter=1, file="q1-morning.csv", published=FEBRUARY),
            _page(quarter=1, file="q1-noon.csv", published="2026-02-12T12:00:00"),
        )

    assert (
        f"{PAGES} links to more than one revision of 2025-Q2 published on"
        f" 2026-02-12, whose keys would be one: {FILES}/q1-morning.csv and"
        f" {FILES}/q1-noon.csv"
    ) in str(raised.value)


def test_one_file_for_two_quarters_is_refused() -> None:
    with pytest.raises(FetchError) as raised:
        _offered(
            _page(quarter=1, file="q.csv", published=FIRST_OF_Q1),
            _page(quarter=2, file="q.csv", published=FIRST_OF_Q2),
        )

    assert (
        f"{PAGES} links to one file for more than one key, 2025-Q2 and 2025-Q3:"
        f" {FILES}/q.csv"
    ) in str(raised.value)


def test_a_page_that_does_not_say_when_it_was_published_is_refused() -> None:
    # Its files could not be told from the others of their quarter
    with pytest.raises(FetchError) as raised:
        _offered(_page(quarter=1, file="q1.csv", published=None))

    assert (
        f"{CHILDREN} answered with a page without its date_gmt, which tells a"
        " period's files apart"
    ) in str(raised.value)


def test_a_quarter_with_no_file_is_refused_not_left_out() -> None:
    with pytest.raises(FetchError) as raised:
        _offered(
            _page(quarter=3, file="q3.csv", published=FEBRUARY),
            _page(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
        )

    assert f"{PAGES} links to no file for 2025-Q3" in str(raised.value)


def test_pages_that_link_to_no_file_offer_nothing() -> None:
    # discover refuses it, as it refuses a page that links to nothing
    assert _offered() == {}

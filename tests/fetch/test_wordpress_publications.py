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
# What a link of each says after its name, as NHS England writes them
FIRST = " (CSV, 165KB)"
REVISED = " (revised 2026-02-12) (CSV, 165KB)"


def _page(
    *, quarter: int, file: str, says: str, published: str | None
) -> dict[str, object]:
    # A page of one quarter of 2025-26, linking to its file
    text = f"Assessments 2025-26: Quarter {quarter}{says}"
    page: dict[str, object] = {
        "link": f"{SITE}/2025-26/{file}/",
        "content": {"rendered": f'<a href="{FILES}/{file}">{text}</a>'},
    }
    return page if published is None else {"date_gmt": published, **page}


def _first(*, quarter: int, file: str, published: str | None) -> dict[str, object]:
    return _page(quarter=quarter, file=file, says=FIRST, published=published)


def _revised(*, quarter: int, file: str, published: str | None) -> dict[str, object]:
    return _page(quarter=quarter, file=file, says=REVISED, published=published)


def _offered(*pages: object) -> dict[str, str]:
    return publications_offered(
        text=json.dumps(list(pages)), listing=LISTING, step=Step.QUARTER, asked=CHILDREN
    )


def _refusal(*pages: object) -> str:
    with pytest.raises(FetchError) as raised:
        _offered(*pages)
    return str(raised.value)


def test_a_quarters_first_file_is_keyed_by_the_quarter_and_a_revision_by_its_day() -> (
    None
):
    # In time order, whatever order the pages are answered in: a quarter of
    # two files and a quarter of one
    found = _offered(
        _first(quarter=2, file="q2.csv", published=FIRST_OF_Q2),
        _revised(quarter=1, file="q1-revised.csv", published=FEBRUARY),
        _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
    )

    assert found == {
        "2025-Q2": f"{FILES}/q1.csv",
        "2025-Q2-revised-2026-02-12": f"{FILES}/q1-revised.csv",
        "2025-Q3": f"{FILES}/q2.csv",
    }
    assert list(found) == sorted(found)


def test_each_revision_of_a_quarter_is_a_key_of_its_own() -> None:
    found = _offered(
        _revised(quarter=1, file="q1-august.csv", published=AUGUST),
        _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
        _revised(quarter=1, file="q1-february.csv", published=FEBRUARY),
    )

    assert found == {
        "2025-Q2": f"{FILES}/q1.csv",
        "2025-Q2-revised-2026-02-12": f"{FILES}/q1-february.csv",
        "2025-Q2-revised-2026-08-13": f"{FILES}/q1-august.csv",
    }


def test_a_revision_arriving_leaves_the_key_of_the_file_it_revises() -> None:
    # So a quarter held from before its revision is not fetched again
    before = _offered(_first(quarter=1, file="q1.csv", published=FIRST_OF_Q1))

    after = _offered(
        _revised(quarter=1, file="q1-revised.csv", published=FEBRUARY),
        _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
    )

    assert before.items() <= after.items()


def test_a_first_page_dated_anew_moves_no_key() -> None:
    # Its file is the quarter's first by what its link says, not by its date,
    # so the keys stay with their files even when it is dated after its
    # revision, or not at all
    before = _offered(
        _revised(quarter=1, file="q1-revised.csv", published=FEBRUARY),
        _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
    )

    for published in (AUGUST, None):
        assert (
            _offered(
                _revised(quarter=1, file="q1-revised.csv", published=FEBRUARY),
                _first(quarter=1, file="q1.csv", published=published),
            )
            == before
        )


def test_a_revision_is_read_by_its_link_in_any_case() -> None:
    found = _offered(
        _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
        _page(quarter=1, file="q1-r.csv", says=" (Revised)", published=FEBRUARY),
    )

    assert found["2025-Q2-revised-2026-02-12"] == f"{FILES}/q1-r.csv"


def test_a_revision_linked_again_on_a_page_of_its_day_is_one_revision() -> None:
    found = _offered(
        _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
        _revised(quarter=1, file="q1-revised.csv", published=FEBRUARY),
        _revised(quarter=1, file="q1-revised.csv", published="2026-02-12T12:00:00"),
    )

    assert found == {
        "2025-Q2": f"{FILES}/q1.csv",
        "2025-Q2-revised-2026-02-12": f"{FILES}/q1-revised.csv",
    }


def test_a_revision_linked_from_pages_of_two_days_is_refused() -> None:
    # As when a quarter's first page links its later revision too: dated by
    # the older page, a newer revision would be taken for an older one
    first = _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1)
    html = first["content"]
    assert isinstance(html, dict)
    linked = (
        f'{html["rendered"]}<a href="{FILES}/q1-august.csv">Assessments 2025-26:'
        " Quarter 1 (revised 2026-08-13)</a>"
    )

    problem = _refusal(
        {**first, "content": {"rendered": linked}},
        _revised(quarter=1, file="q1-february.csv", published=FEBRUARY),
        _revised(quarter=1, file="q1-august.csv", published=AUGUST),
    )

    assert (
        f"{PAGES} links to one revision, {FILES}/q1-august.csv, from pages"
        " published on 2025-09-11 and 2026-08-13, so which day it is of is not"
        " for a run to guess"
    ) in problem


def test_a_quarter_before_the_start_is_passed_over() -> None:
    html = f'<a href="{FILES}/q4.csv">Assessments 2024-25: Quarter 4 (revised)</a>'
    old = {"link": f"{SITE}/2024-25/q4/", "content": {"rendered": html}}

    found = _offered(old, _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1))

    assert found == {"2025-Q2": f"{FILES}/q1.csv"}


def test_a_new_quarter_named_as_the_last_is_refused_not_taken_as_a_revision() -> None:
    # As when a page copied for the next quarter has its link moved but not
    # its text: two first files of one quarter
    problem = _refusal(
        _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
        _first(quarter=1, file="q2.csv", published=FIRST_OF_Q2),
    )

    assert (
        f"{PAGES} links to more than one file for 2025-Q2: {FILES}/q1.csv and"
        f" {FILES}/q2.csv"
    ) in problem


def test_a_revision_whose_first_file_is_gone_is_refused() -> None:
    # As when the first file's page is taken down: the quarter's key holds the
    # first file, and is not moved to the revision
    problem = _refusal(
        _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
        _revised(quarter=2, file="q2-revised.csv", published=FEBRUARY),
    )

    assert (
        f"{PAGES} links to a revision of 2025-Q3, but to no first file of it,"
        " which its key holds"
    ) in problem


def test_two_revisions_of_a_quarter_published_on_one_day_are_refused() -> None:
    # Their keys would be one, as two on one page are
    problem = _refusal(
        _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
        _revised(quarter=1, file="q1-morning.csv", published=FEBRUARY),
        _revised(quarter=1, file="q1-noon.csv", published="2026-02-12T12:00:00"),
    )

    assert (
        f"{PAGES} links to more than one revision for 2025-Q2-revised-2026-02-12:"
        f" {FILES}/q1-morning.csv and {FILES}/q1-noon.csv"
    ) in problem


@pytest.mark.parametrize(
    "pages",
    [
        (
            _first(quarter=1, file="q.csv", published=FIRST_OF_Q1),
            _first(quarter=2, file="q.csv", published=FIRST_OF_Q2),
        ),
        (
            _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
            _first(quarter=2, file="q2.csv", published=FIRST_OF_Q2),
            _revised(quarter=1, file="q.csv", published=FEBRUARY),
            _revised(quarter=2, file="q.csv", published=FEBRUARY),
        ),
    ],
    ids=["a first file", "a revision"],
)
def test_one_file_for_two_quarters_is_refused(pages: tuple[object, ...]) -> None:
    problem = _refusal(*pages)

    assert (
        f"{PAGES} links to one file for more than one key, 2025-Q2 and 2025-Q3:"
        f" {FILES}/q.csv"
    ) in problem


def test_one_file_as_a_quarters_first_and_its_revision_is_refused() -> None:
    problem = _refusal(
        _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
        _revised(quarter=1, file="q1.csv", published=FEBRUARY),
    )

    assert (
        f"{PAGES} links to one file for more than one key, 2025-Q2 and"
        f" 2025-Q2-revised-2026-02-12: {FILES}/q1.csv"
    ) in problem


def test_a_revision_whose_page_does_not_say_when_it_was_published_is_refused() -> None:
    # Its key could not be dated
    problem = _refusal(
        _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
        _revised(quarter=1, file="q1-revised.csv", published=None),
    )

    assert (
        f"{CHILDREN} answered with a page without its date_gmt, which dates the"
        " revision it links to"
    ) in problem


def test_a_quarter_with_no_file_is_refused_not_left_out() -> None:
    problem = _refusal(
        _first(quarter=3, file="q3.csv", published=FEBRUARY),
        _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
    )

    assert f"{PAGES} links to no file for 2025-Q3" in problem


def test_pages_that_link_to_no_file_offer_nothing() -> None:
    # discover refuses it, as it refuses a page that links to nothing
    assert _offered() == {}

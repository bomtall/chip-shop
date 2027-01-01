import json

import pytest

from fryer.core.declaration import PageListing
from fryer.core.passed_revisions import PassedRevision
from fryer.core.period import Step
from fryer.core.revision_dating import RevisionDating
from fryer.fetch.errors import FetchError
from fryer.fetch.wordpress_publications import Revisions, publications_offered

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


def _listed(
    *,
    pages: tuple[object, ...],
    dated_by: RevisionDating,
    passed_over: tuple[PassedRevision, ...],
) -> dict[str, str]:
    return publications_offered(
        text=json.dumps(list(pages)),
        listing=LISTING,
        step=Step.QUARTER,
        asked=CHILDREN,
        revisions=Revisions(dated_by=dated_by, passed_over=passed_over),
    )


def _offered(*pages: object) -> dict[str, str]:
    return _listed(pages=pages, dated_by=RevisionDating.PAGE, passed_over=())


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


@pytest.mark.parametrize("says", [" (Revised)", "- May Revisions (CSV, 49KB)"])
def test_a_revision_is_read_by_its_link_in_any_case(says: str) -> None:
    # Whether its link says it is revised or one of the quarter's revisions,
    # as NHS England links 2014-15's first quarter's of May 2015
    found = _offered(
        _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
        _page(quarter=1, file="q1-r.csv", says=says, published=FEBRUARY),
    )

    assert found == {
        "2025-Q2": f"{FILES}/q1.csv",
        "2025-Q2-revised-2026-02-12": f"{FILES}/q1-r.csv",
    }


# A quarter's revisions of February and August 2026, as a source passes each
# over, by its key and its file
FEBRUARY_PASSED = PassedRevision(
    key="2025-Q2-revised-2026-02-12", url=f"{FILES}/q1-february.csv"
)
AUGUST_PASSED = PassedRevision(
    key="2025-Q2-revised-2026-08-13", url=f"{FILES}/q1-august.csv"
)


def test_a_revision_passed_over_is_left_out_and_its_quarter_kept() -> None:
    # Its first file and other revisions kept, as the source says its file
    # cannot be read as the others are
    pages = (
        _revised(quarter=1, file="q1-august.csv", published=AUGUST),
        _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
        _revised(quarter=1, file="q1-february.csv", published=FEBRUARY),
    )

    found = _listed(
        pages=pages, dated_by=RevisionDating.PAGE, passed_over=(AUGUST_PASSED,)
    )

    assert found == {
        "2025-Q2": f"{FILES}/q1.csv",
        "2025-Q2-revised-2026-02-12": f"{FILES}/q1-february.csv",
    }


def test_a_revision_passed_over_that_is_not_linked_is_refused() -> None:
    # As when its file is taken down, or its heading dated anew, so the
    # source names a key no longer read
    pages = (
        _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
        _revised(quarter=1, file="q1-february.csv", published=FEBRUARY),
    )
    september = PassedRevision(
        key="2025-Q2-revised-2026-09-01", url=f"{FILES}/q1-september.csv"
    )

    with pytest.raises(FetchError) as raised:
        _listed(
            pages=pages,
            dated_by=RevisionDating.PAGE,
            passed_over=(FEBRUARY_PASSED, september),
        )

    assert (
        f"{PAGES} links to no revision 2025-Q2-revised-2026-09-01, which its"
        " source passes over, so its file is gone or linked under another key"
    ) in str(raised.value)


def test_a_file_linked_anew_under_a_key_passed_over_is_refused() -> None:
    # As when a corrected file is put up under the same heading, so it is
    # read, not passed over as the file it replaces was
    pages = (
        _first(quarter=1, file="q1.csv", published=FIRST_OF_Q1),
        _revised(quarter=1, file="q1-february-corrected.csv", published=FEBRUARY),
    )

    with pytest.raises(FetchError) as raised:
        _listed(
            pages=pages, dated_by=RevisionDating.PAGE, passed_over=(FEBRUARY_PASSED,)
        )

    assert (
        f"{PAGES} links to {FILES}/q1-february-corrected.csv for"
        f" 2025-Q2-revised-2026-02-12, not {FILES}/q1-february.csv, the file its"
        " source passes over, so a file linked anew is read, not passed over"
        " unseen"
    ) in str(raised.value)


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


# How a year's page heads each quarter's files, where a source dates a
# revision by its heading, as NHS England's pages of 2016-17 do
HEADED_Q1 = (
    "Quarter 1 2025/26 Data (April, May, June 2025; released 11 September 2025;"
    " originally revised 5th December 2025)"
)
HEADED_Q2 = (
    "Quarter 2 2025/26 Data (July, August, September 2025; released 11 December"
    " 2025, originally revised 23 May 2026</strong><strong>)"
)
REVISED_LINK = "-Revised (CSV, 48KB)"


def _linked(*, quarter: int, file: str, says: str) -> str:
    return f'<a href="{FILES}/{file}">Assessments 2025-26: Quarter {quarter}{says}</a>'


def _year_page(*parts: tuple[str, list[str]]) -> dict[str, object]:
    # A year's page, each quarter's links under its heading, asked for no
    # day it was published
    html = "".join(
        f"<h4><strong>{heading}</strong></h4><p>{'<br />'.join(links)}</p>"
        for heading, links in parts
    )
    return {"link": f"{SITE}/2025-26/", "content": {"rendered": html}}


def _quarter_headed(*, quarter: int, heading: str) -> tuple[str, list[str]]:
    # A quarter's revision and first file under its heading
    return (
        heading,
        [
            _linked(quarter=quarter, file=f"q{quarter}-revised.csv", says=REVISED_LINK),
            _linked(quarter=quarter, file=f"q{quarter}.csv", says=FIRST),
        ],
    )


def _offered_by_heading(*pages: object) -> dict[str, str]:
    return _listed(pages=pages, dated_by=RevisionDating.HEADING, passed_over=())


def _refusal_by_heading(*pages: object) -> str:
    with pytest.raises(FetchError) as raised:
        _offered_by_heading(*pages)
    return str(raised.value)


def test_a_revision_is_dated_by_the_day_its_heading_says() -> None:
    # Its day of the month as an ordinal or not, at the end of the heading's
    # brackets or not, and no page asked when it was published
    found = _offered_by_heading(
        _year_page(
            _quarter_headed(quarter=1, heading=HEADED_Q1),
            _quarter_headed(quarter=2, heading=HEADED_Q2),
        )
    )

    assert found == {
        "2025-Q2": f"{FILES}/q1.csv",
        "2025-Q2-revised-2025-12-05": f"{FILES}/q1-revised.csv",
        "2025-Q3": f"{FILES}/q2.csv",
        "2025-Q3-revised-2026-05-23": f"{FILES}/q2-revised.csv",
    }


@pytest.mark.parametrize(
    "heading",
    [
        "Quarter 1 2025/26 Data (April, May, June 2025; released 11 September 2025)",
        "Quarter 1 2025/26 Data (April, May, June 2025; originally revised)",
        "Quarter 1 2025/26 Data (originally revised 31 June 2025)",
        (
            "Quarter 1 2025/26 Data (originally revised 1 May 2025, and then revised"
            " 4th December 2025)"
        ),
        # As NHS England heads 2014-15's third quarter
        (
            "Quarter 3 2014/15 Data (October, November, December 2014; originally"
            " revised 1 May 2015, and then 4th December 2015)"
        ),
    ],
    ids=["no revision", "no day", "a day that is none", "revised twice", "two days"],
)
def test_a_revision_whose_heading_does_not_say_once_when_is_refused(
    heading: str,
) -> None:
    problem = _refusal_by_heading(
        _year_page(_quarter_headed(quarter=1, heading=heading))
    )

    assert (
        f"{CHILDREN} answered with a page linking to a revision,"
        f" {FILES}/q1-revised.csv, under a heading that does not say once the day"
        f" it was revised, which dates it: {heading!r}"
    ) in problem


def test_a_revision_linked_under_headings_of_two_days_is_refused() -> None:
    # Which day it is of is not for a run to guess
    heading, links = _quarter_headed(quarter=1, heading=HEADED_Q1)
    again = _linked(quarter=1, file="q1-revised.csv", says=REVISED_LINK)

    problem = _refusal_by_heading(_year_page((heading, links), (HEADED_Q2, [again])))

    assert (
        f"{PAGES} links to one revision, {FILES}/q1-revised.csv, under headings"
        " that say it was revised on 2025-12-05 and 2026-05-23, so which day it"
        " is of is not for a run to guess"
    ) in problem


def test_a_heading_over_revisions_of_two_quarters_is_refused() -> None:
    # As when a quarter's heading is written as no heading, so its revision
    # falls under the last quarter's and would take its day
    q1_heading, q1_links = _quarter_headed(quarter=1, heading=HEADED_Q1)
    _, q2_links = _quarter_headed(quarter=2, heading=HEADED_Q2)
    page = _year_page((q1_heading, q1_links))
    content = page["content"]
    assert isinstance(content, dict)
    unheaded = f"<p><strong>{HEADED_Q2}</strong></p><p>{'<br />'.join(q2_links)}</p>"

    problem = _refusal_by_heading(
        {**page, "content": {"rendered": content["rendered"] + unheaded}}
    )

    assert (
        f"{PAGES} links to revisions of 2025-Q2 and 2025-Q3 under one heading,"
        f" {HEADED_Q1!r}, which dates the revisions of one period alone, so which"
        " day each is of is not for a run to guess"
    ) in problem


# How NHS England heads 2014-15's second and third quarters, each revised on
# two days, the file linked being the one revised last
TWO_DAYS = (
    "Quarter 3 2014/15 Data (October, November, December 2014; originally"
    " revised 1 May 2015, and then 4th December 2015)"
)
# The rest of 2014-15's headings over revisions, as the page writes them
HEADED_IN_2014_15 = {
    TWO_DAYS: "2015-12-04",
    (
        "Quarter 2 2014/15 (July, August, September 2014; originally revised 1 May"
        " 2015, and then 4th December 2015)"
    ): "2015-12-04",
    (
        "Quarter 4 2014/15 Data (January, February, March 2015; released 5 June"
        " 2015; originally revised 4th December 2015)"
    ): "2015-12-04",
    "Quarter 1 2014/15 (April, May, June 2014; revised 1 May 2015)": "2015-05-01",
    (
        "Superseded; Q1 2014/15 (originally revised 5 September 2014, and then 4th"
        " December 2015)"
    ): "2015-12-04",
}


def _offered_by_last_day(*pages: object) -> dict[str, str]:
    return _listed(
        pages=pages, dated_by=RevisionDating.HEADING_LAST_DAY, passed_over=()
    )


@pytest.mark.parametrize(("heading", "day"), HEADED_IN_2014_15.items())
def test_a_revision_is_dated_by_the_last_day_its_heading_says(
    heading: str, day: str
) -> None:
    # Whether its heading says one day or two, the last closing it
    found = _offered_by_last_day(
        _year_page(_quarter_headed(quarter=1, heading=heading))
    )

    assert found == {
        "2025-Q2": f"{FILES}/q1.csv",
        f"2025-Q2-revised-{day}": f"{FILES}/q1-revised.csv",
    }


@pytest.mark.parametrize(
    "heading",
    [
        "Quarter 1 2025/26 Data (April, May, June 2025; released 11 September 2025)",
        "July 2014 Data (revised data published with Q2 2014/15 data)",
        "Quarter 1 2025/26 Data (originally revised 1 May 2025, and then 31 June 2025)",
        (
            "Quarter 4 2014/15 Data (January, February, March 2015; revised 1 May"
            " 2015; released 5 June 2015)"
        ),
        (
            "Quarter 2 2014/15 (July, August, September 2014; originally revised 4th"
            " December 2015, and then 1 May 2015)"
        ),
        "Quarter 2 2014/15 (originally revised 1 May 2015, and then 1 May 2015)",
        "Quarter 2 2014/15 (revised 4 December 2015, first revised 1 May 2015)",
        "Quarter 2 2014/15 (revised 1 May 2015; next update 4 June 2016)",
    ],
    ids=[
        "no revision",
        "no day last",
        "a last day that is none",
        "a day it was released after",
        "days out of order",
        "a day twice",
        "days joined otherwise",
        "another day after",
    ],
)
def test_a_revision_whose_heading_does_not_say_its_days_in_order_is_refused(
    heading: str,
) -> None:
    with pytest.raises(FetchError) as raised:
        _offered_by_last_day(_year_page(_quarter_headed(quarter=1, heading=heading)))

    assert (
        f"{CHILDREN} answered with a page linking to a revision,"
        f" {FILES}/q1-revised.csv, under a heading that does not say the days it"
        " was revised in order, each after the first following ', and then', and"
        f" nothing after the last, which dates it: {heading!r}"
    ) in str(raised.value)


def test_two_revisions_under_a_heading_of_two_days_are_refused() -> None:
    # Each would be dated by the last, and which is of which day is not for a
    # run to guess by their places
    heading, links = _quarter_headed(quarter=1, heading=TWO_DAYS)
    other = _linked(quarter=1, file="q1-may.csv", says=REVISED_LINK)

    with pytest.raises(FetchError) as raised:
        _offered_by_last_day(_year_page((heading, [*links, other])))

    assert (
        f"{PAGES} links to more than one revision for 2025-Q2-revised-2015-12-04:"
        f" {FILES}/q1-revised.csv and {FILES}/q1-may.csv"
    ) in str(raised.value)


def test_a_heading_dated_by_its_last_day_over_two_quarters_is_refused() -> None:
    q1_heading, q1_links = _quarter_headed(quarter=1, heading=TWO_DAYS)
    _, q2_links = _quarter_headed(quarter=2, heading=HEADED_Q2)

    with pytest.raises(FetchError) as raised:
        _offered_by_last_day(_year_page((q1_heading, [*q1_links, *q2_links])))

    assert f"{PAGES} links to revisions of 2025-Q2 and 2025-Q3 under one heading" in (
        str(raised.value)
    )

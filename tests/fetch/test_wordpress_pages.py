import json
from datetime import UTC, datetime

import pytest

from fryer.core.declaration import PageListing
from fryer.core.period import Step
from fryer.core.wordpress_fields import lists_parents
from fryer.fetch.errors import FetchError
from fryer.fetch.wordpress_pages import (
    MOST_PAGES,
    children_asked,
    files_offered,
    named_files,
    pages_asked,
)

PAGES = "https://www.example.org/wp-json/wp/v2/pages?parent=7"
SITE = "https://www.example.org/statistics"
FILES = f"{SITE}/uploads"
LISTING = PageListing(
    kind="wordpress_pages",
    url=PAGES,
    media_type="application/json",
    names=("Monthly sales %B %Y", "Sales for %B %Y"),
    suffix=".csv",
    start="2025-11",
)
# As a source that publishes some months as XLS and the rest as XLSX lists them
WORKBOOKS = PageListing(
    kind="wordpress_pages",
    url=PAGES,
    media_type="application/json",
    names=("Monthly sales %B %Y",),
    suffix=".xlsx; .xls",
    start="2025-11",
)


def _link(*, name: str, text: str) -> str:
    return f'<li><a href="{FILES}/{name}">{text}</a></li>'


def _page(*links: str, link: str = f"{SITE}/sales-2025-26/") -> dict[str, object]:
    html = f"<h3>Files</h3>\n<ul>{''.join(links)}</ul>"
    return {"link": link, "content": {"rendered": html, "protected": False}}


def _answer(*pages: object) -> str:
    return json.dumps(list(pages))


def _offered(*, text: str, listing: PageListing = LISTING) -> dict[str, str]:
    return files_offered(text=text, listing=listing, step=Step.MONTH, asked=PAGES)


NOVEMBER = _link(name="Nov-2025-x1.csv", text="Monthly sales November 2025 (CSV, 28KB)")
DECEMBER = _link(name="Dec-2025-y2.csv", text="Monthly sales December 2025 (CSV, 28KB)")
JANUARY = _link(name="Jan-2026-z3.csv", text="Monthly sales January 2026 (CSV, 28KB)")


@pytest.mark.parametrize(
    ("url", "asked"),
    [
        (PAGES, f"{PAGES}&per_page=100"),
        (
            "https://www.example.org/wp-json/wp/v2/pages",
            "https://www.example.org/wp-json/wp/v2/pages?per_page=100",
        ),
    ],
    ids=["a query", "no query"],
)
def test_every_page_is_asked_for_at_once(url: str, asked: str) -> None:
    listing = PageListing(
        kind="wordpress_pages",
        url=url,
        media_type="application/json",
        names=("Monthly sales %B %Y",),
        suffix=".csv",
        start="2025-11",
    )

    assert pages_asked(listing=listing) == asked


def test_each_file_is_the_month_its_link_names_at_its_url() -> None:
    text = _answer(
        _page(JANUARY, link=f"{SITE}/sales-2026-27/"), _page(DECEMBER, NOVEMBER)
    )

    assert _offered(text=text) == {
        "2025-11": f"{FILES}/Nov-2025-x1.csv",
        "2025-12": f"{FILES}/Dec-2025-y2.csv",
        "2026-01": f"{FILES}/Jan-2026-z3.csv",
    }


def test_a_link_is_read_by_any_of_the_names_and_by_its_start() -> None:
    # What follows the period, its type, size or a revision, is passed over,
    # however it is written
    text = _answer(
        _page(
            _link(name="a.csv", text="Monthly sales November 2025"),
            _link(name="b.csv", text="Sales for December 2025 CSV (revised 1.2.26"),
            _link(name="c.csv", text="Monthly   sales  January 2026(CSV)"),
        )
    )

    assert _offered(text=text) == {
        "2025-11": f"{FILES}/a.csv",
        "2025-12": f"{FILES}/b.csv",
        "2026-01": f"{FILES}/c.csv",
    }


@pytest.mark.parametrize(
    ("name", "text"),
    [
        ("Nov-2025.xls", "Monthly sales November 2025 (XLS, 421KB)"),
        ("Nov-2025.pdf", "Statistical commentary November 2025 (PDF)"),
        ("Nov-2025-summary.csv", "Summary of sales November 2025 (CSV)"),
        ("Nov-2025.csv.zip", "Monthly sales November 2025 (ZIP)"),
        ("2025.csv", "Monthly sales 2025 (CSV)"),
    ],
    ids=["a spreadsheet", "a commentary", "another file", "a zip", "no month"],
)
def test_a_link_named_or_typed_otherwise_is_passed_over(name: str, text: str) -> None:
    answer = _answer(_page(NOVEMBER, _link(name=name, text=text)))

    assert _offered(text=answer) == {"2025-11": f"{FILES}/Nov-2025-x1.csv"}


def test_a_link_is_read_by_any_of_the_suffixes() -> None:
    # Each a key, a commentary still passed over
    text = _answer(
        _page(
            _link(name="Jan-2026.xlsx", text="Monthly sales January 2026 (XLSX)"),
            _link(name="Dec-2025.xls", text="Monthly sales December 2025 (XLS)"),
            _link(name="Nov-2025.xlsx", text="Monthly sales November 2025 (XLSX)"),
            _link(name="Nov-2025.pdf", text="Monthly sales November 2025 (PDF)"),
        )
    )

    assert _offered(text=text, listing=WORKBOOKS) == {
        "2025-11": f"{FILES}/Nov-2025.xlsx",
        "2025-12": f"{FILES}/Dec-2025.xls",
        "2026-01": f"{FILES}/Jan-2026.xlsx",
    }


def test_a_key_linked_in_two_formats_is_refused() -> None:
    # Which of them is the key's is not for a run to guess
    text = _answer(
        _page(
            _link(name="Nov-2025.xlsx", text="Monthly sales November 2025 (XLSX)"),
            _link(name="Nov-2025.xls", text="Monthly sales November 2025 (XLS)"),
        )
    )

    with pytest.raises(FetchError) as raised:
        _offered(text=text, listing=WORKBOOKS)

    assert "links to more than one file for 2025-11" in str(raised.value)


def test_a_file_before_the_start_is_passed_over() -> None:
    text = _answer(
        _page(NOVEMBER, _link(name="Oct.csv", text="Monthly sales October 2025"))
    )

    assert _offered(text=text) == {"2025-11": f"{FILES}/Nov-2025-x1.csv"}


def test_a_relative_link_is_read_from_its_page() -> None:
    page = {
        "link": f"{SITE}/sales-2025-26/",
        "content": {
            "rendered": '<a href="../uploads/n.csv">Monthly sales November 2025</a>'
        },
    }

    assert _offered(text=_answer(page)) == {"2025-11": f"{FILES}/n.csv"}


def test_one_file_linked_twice_is_one_key() -> None:
    text = _answer(_page(NOVEMBER), _page(NOVEMBER, link=f"{SITE}/latest/"))

    assert _offered(text=text) == {"2025-11": f"{FILES}/Nov-2025-x1.csv"}


def test_two_files_for_one_key_are_refused() -> None:
    # Which is the month's file is not for a run to guess, as when a page
    # names one month's file as another's
    text = _answer(
        _page(NOVEMBER, _link(name="Nov-2025-v2.csv", text="Sales for November 2025"))
    )

    with pytest.raises(FetchError) as raised:
        _offered(text=text)

    assert (
        f"{PAGES} links to more than one file for 2025-11: {FILES}/Nov-2025-x1.csv"
        f" and {FILES}/Nov-2025-v2.csv"
    ) in str(raised.value)


def test_one_file_for_two_keys_is_refused() -> None:
    # As when a link is copied for a new month and its text changed, but not
    # where it goes, so the new month would be built from the old one's file
    copied = _link(name="Nov-2025-x1.csv", text="Monthly sales December 2025 (CSV)")
    text = _answer(_page(copied, NOVEMBER))

    with pytest.raises(FetchError) as raised:
        _offered(text=text)

    assert (
        f"{PAGES} links to one file for more than one key, 2025-11 and 2025-12:"
        f" {FILES}/Nov-2025-x1.csv"
    ) in str(raised.value)


def test_a_month_named_otherwise_is_refused_not_left_out() -> None:
    # December's link written as the source might change it, so the months
    # around it are listed and it is not
    renamed = _link(name="Dec-2025-y2.csv", text="Sales monthly December 2025 (CSV)")
    text = _answer(_page(JANUARY, renamed, NOVEMBER))

    with pytest.raises(FetchError) as raised:
        _offered(text=text)

    assert (
        f"{PAGES} links to no file for 2025-12, of the month keys from its start,"
        " 2025-11, to the newest it links to, 2026-01: a file named otherwise than"
        " its names, or one gone"
    ) in str(raised.value)


def test_a_start_no_longer_linked_is_refused() -> None:
    # As when the page of the oldest year is taken down, or laid out otherwise
    text = _answer(_page(JANUARY, DECEMBER))

    with pytest.raises(FetchError) as raised:
        _offered(text=text)

    assert f"{PAGES} links to no file for 2025-11, of the month keys" in str(
        raised.value
    )


def test_keys_of_a_year_are_read_as_their_step_writes_them() -> None:
    listing = PageListing(
        kind="wordpress_pages",
        url=PAGES,
        media_type="application/json",
        names=("Sales %Y/",),
        suffix=".csv",
        start="2024",
    )
    text = _answer(
        _page(
            _link(name="s2425.csv", text="Sales 2024/25 full extract (CSV)"),
            _link(name="s2526.csv", text="Sales 2025/26 full extract (CSV)"),
            _link(name="s2324.xlsx", text="Sales 2023/24 full extract (CSV)"),
        )
    )

    found = files_offered(text=text, listing=listing, step=Step.YEAR, asked=PAGES)

    assert found == {"2024": f"{FILES}/s2425.csv", "2025": f"{FILES}/s2526.csv"}


def test_pages_that_link_to_no_file_offer_nothing() -> None:
    # discover refuses it, as it refuses a page that links to nothing
    assert _offered(text=_answer(_page(), _page(link=f"{SITE}/data-quality/"))) == {}


@pytest.mark.parametrize(
    ("text", "problem"),
    [
        ("<html>Down for maintenance</html>", "answered with what is not JSON"),
        (json.dumps({"code": "rest_no_route"}), "answered with no list of pages"),
        (
            _answer(*[_page(NOVEMBER)] * MOST_PAGES),
            "answered with 100 pages, as many as WordPress gives at once",
        ),
    ],
    ids=["not JSON", "not a list", "a full answer"],
)
def test_an_answer_that_is_not_pages_is_refused(text: str, problem: str) -> None:
    with pytest.raises(FetchError) as raised:
        _offered(text=text)

    assert f"{PAGES} {problem}" in str(raised.value)


@pytest.mark.parametrize(
    "page",
    [
        "a page",
        {"content": {"rendered": NOVEMBER}},
        {"link": SITE, "content": "<p>x</p>"},
        {"link": SITE, "content": {"raw": NOVEMBER}},
        {"link": 7, "content": {"rendered": NOVEMBER}},
    ],
    ids=["not an object", "no link", "no object", "no rendered html", "a number"],
)
def test_a_page_laid_out_otherwise_is_refused(page: object) -> None:
    with pytest.raises(FetchError) as raised:
        _offered(text=_answer(_page(NOVEMBER), page))

    assert f"{PAGES} answered with a page without its link and the html" in str(
        raised.value
    )


def test_a_page_is_read_with_when_it_was_published_where_the_answer_says() -> None:
    dated = {**_page(NOVEMBER), "date_gmt": "2026-02-12T09:30:10"}
    text = _answer(dated, _page(DECEMBER, link=f"{SITE}/sales-2025-26-december/"))

    files = list(named_files(text=text, listing=LISTING, asked=PAGES))

    assert [file.published for file in files] == [
        datetime(2026, 2, 12, 9, 30, 10, tzinfo=UTC),
        None,
    ]


@pytest.mark.parametrize(
    "published",
    ["12/02/2026 09:30", "2026-02-12T09:30:10+01:00", 1770888610],
    ids=["not a time", "with a zone", "a number"],
)
def test_a_page_published_at_no_time_in_utc_is_refused(published: object) -> None:
    # WordPress gives date_gmt in UTC with no zone, so anything else is a page
    # laid out otherwise
    text = _answer({**_page(NOVEMBER), "date_gmt": published})

    with pytest.raises(FetchError) as raised:
        _offered(text=text)

    assert f"{PAGES} answered with a page whose date_gmt is not a time" in str(
        raised.value
    )


def _quarters(*, url: str) -> PageListing:
    return PageListing(
        kind="wordpress_pages",
        url=url,
        media_type="application/json",
        names=("Assessments {financial_year}: Quarter {financial_quarter}",),
        suffix=".csv",
        start="2026-Q2",
    )


# The year pages of a work area, each asked for its id alone, and the url
# that asks for the pages under them
QUARTERS = _quarters(url=f"{PAGES}&_fields=id")
CHILDREN = (
    "https://www.example.org/wp-json/wp/v2/pages?parent=96,812"
    "&_fields=link,content,date_gmt&per_page=100"
)


def _quarters_offered(*, text: str) -> dict[str, str]:
    return files_offered(text=text, listing=QUARTERS, step=Step.QUARTER, asked=CHILDREN)


def test_a_url_asking_for_ids_alone_lists_the_parents() -> None:
    # Pages without their html have no links to read, so their children's are
    assert lists_parents(listing=QUARTERS)


@pytest.mark.parametrize(
    "url",
    [f"{PAGES}&_fields=id,link,content", f"{PAGES}&_fields=link,content", PAGES],
    ids=["ids and html", "html", "every field"],
)
def test_a_url_asking_for_html_lists_the_pages_that_link(url: str) -> None:
    assert not lists_parents(listing=_quarters(url=url))


def test_the_parents_are_asked_for_as_any_pages_are() -> None:
    assert pages_asked(listing=QUARTERS) == f"{PAGES}&_fields=id&per_page=100"


def test_the_children_of_every_parent_are_asked_for_at_once() -> None:
    # Each with what the listing reads of it, in place of the parents' ids,
    # when it was published too, which tells a quarter's revisions apart
    text = json.dumps([{"id": 812}, {"id": 96}, {"id": 812}])

    assert children_asked(text=text, listing=QUARTERS) == CHILDREN


@pytest.mark.parametrize(
    ("text", "problem"),
    [
        (_answer(), "answered with no pages, so none has children to ask for"),
        (_answer({"link": SITE}), "answered with a page without its id"),
        (_answer({"id": "812"}), "answered with a page without its id"),
        (_answer({"id": True}), "answered with a page without its id"),
        (_answer("a page"), "answered with a page without its id"),
        ("<html>Down for maintenance</html>", "answered with what is not JSON"),
        (
            _answer(*[{"id": 1}] * MOST_PAGES),
            "answered with 100 pages, as many as WordPress gives at once",
        ),
    ],
    ids=[
        "no pages",
        "no id",
        "an id of text",
        "a flag",
        "not an object",
        "not JSON",
        "a full answer",
    ],
)
def test_pages_whose_children_cannot_be_asked_for_are_refused(
    text: str, problem: str
) -> None:
    with pytest.raises(FetchError) as raised:
        children_asked(text=text, listing=QUARTERS)

    assert f"{QUARTERS.url} {problem}" in str(raised.value)


def test_the_children_link_to_the_quarters_of_financial_years() -> None:
    # The quarter from January is in the second of the two years named, and
    # a revision of a quarter before the start, on a page of its own, is
    # passed over
    text = _answer(
        _page(
            _link(name="q2.csv", text="Assessments 2026-27: Quarter 2 (CSV, 133KB)"),
            _link(name="q2.png", text="Assessments 2026-27: Quarter 2"),
            link=f"{SITE}/2026-27/q2/",
        ),
        _page(
            _link(name="q1.csv", text="Assessments 2026-27: Quarter 1 (CSV, 153KB)"),
            link=f"{SITE}/2026-27/q1/",
        ),
        _page(
            _link(name="q4r.csv", text="Assessments 2025-26: Quarter 4 (revised)"),
            link=f"{SITE}/2025-26/q4-revised/",
        ),
        _page(
            _link(name="q4.csv", text="Assessments 2025-26: Quarter 4 (CSV, 155KB)"),
            link=f"{SITE}/2025-26/q4/",
        ),
    )

    found = _quarters_offered(text=text)

    assert found == {"2026-Q2": f"{FILES}/q1.csv", "2026-Q3": f"{FILES}/q2.csv"}


def test_a_quarter_revised_on_a_page_of_its_own_is_refused() -> None:
    # Which is the quarter's file is not for a run to guess, as the source
    # keeps the superseded page beside the revision
    text = _answer(
        _page(
            _link(name="q1r.csv", text="Assessments 2026-27: Quarter 1 (revised)"),
            link=f"{SITE}/2026-27/q1-revised/",
        ),
        _page(
            _link(name="q1.csv", text="Assessments 2026-27: Quarter 1 (CSV, 153KB)"),
            link=f"{SITE}/2026-27/q1/",
        ),
    )

    with pytest.raises(FetchError) as raised:
        _quarters_offered(text=text)

    assert (
        f"{QUARTERS.url} links to more than one file for 2026-Q2: {FILES}/q1r.csv"
        f" and {FILES}/q1.csv"
    ) in str(raised.value)


def test_a_month_of_a_financial_year_is_the_key_of_its_calendar_month() -> None:
    listing = PageListing(
        kind="wordpress_pages",
        url=PAGES,
        media_type="application/json",
        names=("Waiting-lists-{financial_year}-%B",),
        suffix=".xlsx",
        start="2026-02",
    )
    text = _answer(
        _page(
            _link(name="apr.xlsx", text="Waiting-lists-2026-27-April"),
            _link(name="mar.xlsx", text="Waiting-lists-2025-26-March"),
            _link(name="feb.xlsx", text="Waiting-lists-2025-26-February-revised"),
            _link(name="jan.xlsx", text="Waiting-lists-2025-26-January"),
        )
    )

    found = files_offered(text=text, listing=listing, step=Step.MONTH, asked=PAGES)

    assert found == {
        "2026-02": f"{FILES}/feb.xlsx",
        "2026-03": f"{FILES}/mar.xlsx",
        "2026-04": f"{FILES}/apr.xlsx",
    }


@pytest.mark.parametrize(
    ("text", "problem"),
    [
        (
            _answer(*[_page(NOVEMBER)] * MOST_PAGES),
            "answered with 100 pages, as many as WordPress gives at once",
        ),
        (_answer({"id": 812}), "answered with a page without its link and the html"),
    ],
    ids=["a full answer", "a page of ids"],
)
def test_an_answer_of_the_children_not_laid_out_as_pages_names_their_url(
    text: str, problem: str
) -> None:
    # Not the parents', which asked for ids alone, so the error is not laid
    # at the request that was answered as asked
    with pytest.raises(FetchError) as raised:
        _quarters_offered(text=text)

    assert f"{CHILDREN} {problem}" in str(raised.value)
    assert f"{QUARTERS.url} answered" not in str(raised.value)

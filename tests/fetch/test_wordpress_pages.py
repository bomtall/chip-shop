import json

import pytest

from fryer.core.declaration import PageListing
from fryer.core.period import Step
from fryer.fetch.errors import FetchError
from fryer.fetch.wordpress_pages import MOST_PAGES, files_offered, pages_asked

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


def _link(*, name: str, text: str) -> str:
    return f'<li><a href="{FILES}/{name}">{text}</a></li>'


def _page(*links: str, link: str = f"{SITE}/sales-2025-26/") -> dict[str, object]:
    html = f"<h3>Files</h3>\n<ul>{''.join(links)}</ul>"
    return {"link": link, "content": {"rendered": html, "protected": False}}


def _answer(*pages: object) -> str:
    return json.dumps(list(pages))


def _offered(*, text: str, listing: PageListing = LISTING) -> dict[str, str]:
    return files_offered(text=text, listing=listing, step=Step.MONTH)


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

    found = files_offered(text=text, listing=listing, step=Step.YEAR)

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

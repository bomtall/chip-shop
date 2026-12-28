import pytest

from fryer.core.ukhsa_page import Links, PageError, check_links, read_page
from tests.core.ukhsa_pages import NOT_A_URL, SERIES


def _link(*, query: str) -> str:
    return f"{SERIES}?{query}"


def _links(*, next_page: str | None, previous: str | None) -> Links:
    return Links(count=5, next=next_page, previous=previous)


def test_a_page_is_what_it_says_of_itself_and_its_records() -> None:
    page = read_page(
        parsed={"count": 1, "next": None, "previous": None, "results": [{"a": 1}]}
    )

    assert page.links == Links(count=1, next=None, previous=None)
    assert page.records == [{"a": 1}]


@pytest.mark.parametrize(
    ("parsed", "refusal"),
    [
        pytest.param(None, "is not a page of the UKHSA's API", id="not JSON"),
        pytest.param([], "is not a page of the UKHSA's API", id="an empty array"),
        pytest.param(
            {"count": 0, "next": None, "previous": None},
            "is not a page of the UKHSA's API",
            id="no records",
        ),
        pytest.param(
            {"count": 0, "next": None, "previous": None, "results": None},
            "is not a page of the UKHSA's API",
            id="records that are not a list",
        ),
        pytest.param(
            {"count": "1", "next": None, "previous": None, "results": []},
            "does not say what page it is as the UKHSA's API does",
            id="a count written as text",
        ),
        pytest.param(
            {"count": -1, "next": None, "previous": None, "results": []},
            "does not say what page it is as the UKHSA's API does",
            id="a count below none",
        ),
        pytest.param(
            {"count": 1, "next": 2, "previous": None, "results": []},
            "does not say what page it is as the UKHSA's API does",
            id="a link that is not text",
        ),
        pytest.param(
            {"count": 1, "previous": None, "results": []},
            "does not say what page it is as the UKHSA's API does",
            id="a link missing",
        ),
        pytest.param(
            {"count": 1, "next": None, "previous": None, "detail": "", "results": []},
            "does not say what page it is as the UKHSA's API does",
            id="a member more",
        ),
    ],
)
def test_what_is_not_a_page_of_the_api_is_refused(parsed: object, refusal: str) -> None:
    with pytest.raises(PageError) as raised:
        read_page(parsed=parsed)

    assert refusal in str(raised.value)


def test_a_page_between_two_links_to_both() -> None:
    # The page before the second is the first, which a link names by no page
    check_links(
        links=_links(
            next_page=_link(query="format=json&page=3&page_size=2"),
            previous=_link(query="format=json&page_size=2"),
        ),
        number=2,
        pages=3,
    )


def test_only_the_page_a_link_names_is_read() -> None:
    # As the API's cache gives a page whose links lost the format asked for
    check_links(
        links=_links(next_page=_link(query="page=2&page_size=365"), previous=None),
        number=1,
        pages=2,
    )


def test_the_only_page_links_to_none() -> None:
    check_links(links=_links(next_page=None, previous=None), number=1, pages=1)


@pytest.mark.parametrize(
    ("links", "number", "pages", "refusal"),
    [
        pytest.param(
            _links(next_page=_link(query="page=3"), previous=None),
            1,
            2,
            "links to page 3 as its next page, where it is page 1 of 2",
            id="a next past the page after",
        ),
        pytest.param(
            _links(next_page=None, previous=None),
            1,
            2,
            "links to no page as its next page, where it is page 1 of 2",
            id="no next before the last",
        ),
        pytest.param(
            _links(next_page=_link(query="page=3"), previous=_link(query="page=1")),
            2,
            2,
            "links to page 3 as its next page, where it is page 2 of 2",
            id="a next after the last",
        ),
        pytest.param(
            _links(next_page=_link(query="page_size=2"), previous=None),
            1,
            2,
            "links to page 1 as its next page, where it is page 1 of 2",
            id="a next back to the first",
        ),
        pytest.param(
            _links(next_page=None, previous=None),
            2,
            2,
            "links to no page as its previous page, where it is page 2 of 2",
            id="no previous after the first",
        ),
        pytest.param(
            _links(next_page=_link(query="page=2"), previous=_link(query="page=1")),
            1,
            2,
            "links to page 1 as its previous page, where it is page 1 of 2",
            id="a previous before the first",
        ),
        pytest.param(
            _links(next_page=_link(query="page=2&page=3"), previous=None),
            1,
            2,
            "as its next page, which names no one page",
            id="a link naming two pages",
        ),
        pytest.param(
            _links(next_page=_link(query="page=last"), previous=None),
            1,
            2,
            "as its next page, which names no one page",
            id="a link naming a page by no number",
        ),
        pytest.param(
            _links(next_page=_link(query="page=%C2%B2"), previous=None),
            1,
            2,
            "as its next page, which names no one page",
            id="a link naming a page by another digit",
        ),
        pytest.param(
            _links(next_page=NOT_A_URL, previous=None),
            1,
            2,
            f"links to {NOT_A_URL} as its next page, which is not a url",
            id="a link that is not a url",
        ),
    ],
)
def test_links_that_do_not_continue_are_refused(
    links: Links, number: int, pages: int, refusal: str
) -> None:
    with pytest.raises(PageError) as raised:
        check_links(links=links, number=number, pages=pages)

    assert refusal in str(raised.value)

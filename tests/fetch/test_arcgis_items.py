import json

import pytest

from fryer.core.declaration import ItemListing
from fryer.core.period import Step
from fryer.fetch.arcgis_items import items_offered
from fryer.fetch.errors import FetchError

SEARCH = "https://www.example.org/sharing/rest/search?q=releases&f=json"
FILES = "https://www.example.org/sharing/rest/content/items/{item}/data"
LISTING = ItemListing(
    kind="arcgis_items",
    url=SEARCH,
    media_type="application/json",
    names=("SALES_%b_%Y.zip", "SALES_%b_%Y_UK.zip"),
    file_url=FILES,
    start="2025-05",
)


def _file(*, item: str) -> str:
    return FILES.replace("{item}", item)


def _search(*items: object) -> str:
    return json.dumps({"total": len(items), "nextStart": -1, "results": list(items)})


def _item(*, item: str, name: str) -> dict[str, object]:
    return {"id": item, "name": name, "title": "Sales", "type": "CSV Collection"}


def _offered(*, text: str) -> dict[str, str]:
    return items_offered(text=text, listing=LISTING, step=Step.MONTH)


def test_each_release_is_its_month_at_its_items_file() -> None:
    text = _search(
        _item(item="a1", name="SALES_NOV_2025.zip"),
        _item(item="b2", name="SALES_MAY_2025_UK.zip"),
        _item(item="c3", name="SALES_Aug_2025.zip"),
    )

    assert _offered(text=text) == {
        "2025-11": _file(item="a1"),
        "2025-05": _file(item="b2"),
        "2025-08": _file(item="c3"),
    }


@pytest.mark.parametrize(
    "name",
    [
        "SALES_User_Guide_Nov_2025.zip",
        "SALES_NOV_2025_UK_V2.zip",
        "SALES_NOV_2025.csv",
        "SALES_NOVEMBER_2025.zip",
        "OTHER_NOV_2025.zip",
    ],
)
def test_an_item_named_otherwise_is_passed_over(name: str) -> None:
    text = _search(
        _item(item="a1", name="SALES_NOV_2025.zip"), _item(item="z9", name=name)
    )

    assert _offered(text=text) == {"2025-11": _file(item="a1")}


def test_a_release_before_the_start_is_passed_over() -> None:
    text = _search(
        _item(item="a1", name="SALES_MAY_2025.zip"),
        _item(item="b2", name="SALES_FEB_2025_UK.zip"),
    )

    assert _offered(text=text) == {"2025-05": _file(item="a1")}


@pytest.mark.parametrize(
    "item",
    [
        "not an item",
        {"name": "SALES_NOV_2025.zip"},
        {"id": "a1"},
        {"id": "", "name": "SALES_NOV_2025.zip"},
        {"id": 7, "name": "SALES_NOV_2025.zip"},
        {"id": "a1", "name": None},
    ],
    ids=["not an object", "no id", "no name", "an empty id", "a number", "no text"],
)
def test_a_result_without_an_id_and_a_name_is_passed_over(item: object) -> None:
    text = _search(item, _item(item="b2", name="SALES_AUG_2025.zip"))

    assert _offered(text=text) == {"2025-08": _file(item="b2")}


def test_an_id_is_quoted_whole() -> None:
    text = _search(_item(item="../x?y=1", name="SALES_NOV_2025.zip"))

    assert _offered(text=text) == {"2025-11": _file(item="..%2Fx%3Fy%3D1")}


def test_one_item_listed_twice_is_one_release() -> None:
    item = _item(item="a1", name="SALES_NOV_2025.zip")

    assert _offered(text=_search(item, item)) == {"2025-11": _file(item="a1")}


def test_two_items_of_one_release_are_refused() -> None:
    # Which is the release is not for a run to guess
    text = _search(
        _item(item="a1", name="SALES_NOV_2025.zip"),
        _item(item="b2", name="SALES_NOV_2025_UK.zip"),
    )

    with pytest.raises(FetchError) as raised:
        _offered(text=text)

    assert f"{SEARCH} lists more than one item for 2025-11" in str(raised.value)


@pytest.mark.parametrize(
    ("text", "problem"),
    [
        ("<html>Down for maintenance</html>", "answered with what is not JSON"),
        (
            json.dumps({"error": {"code": 400, "message": "Invalid query"}}),
            "answered with an error: {'code': 400",
        ),
        (json.dumps({"total": 0}), "answered with no list of results"),
        (json.dumps([]), "answered with no list of results"),
    ],
    ids=["not JSON", "an error", "no results", "not an object"],
)
def test_a_search_that_is_not_one_is_refused(text: str, problem: str) -> None:
    with pytest.raises(FetchError) as raised:
        _offered(text=text)

    assert f"{SEARCH} {problem}" in str(raised.value)


def test_a_search_of_nothing_offers_nothing() -> None:
    # discover refuses it, as it refuses a page that links to nothing
    assert _offered(text=_search()) == {}

from dataclasses import replace
from typing import TYPE_CHECKING

import marimo as mo
import pytest

from fryer.cli.checkout import DATASETS
from fryer.ui import explore_page
from fryer.ui.areas import REGIONS
from fryer.ui.conditions import Condition, Operator
from fryer.ui.explore import TRUTHS, Filter, explorable_of
from fryer.ui.explore_page import (
    ASSET,
    CHART,
    EITHER,
    FILE,
    Brushed,
    Opened,
    asset_picker,
    brushed_of,
    chart_of,
    chart_picker,
    filter_controls,
    kept_of,
    listed,
    map_of,
    narrowed_of,
    opened_of,
    picked,
    rows_picker,
    set_filters,
    sort_of,
    texts_of,
)
from fryer.ui.relation import QueryRefusedError
from fryer.ui.rows import PAGE, SORT
from tests.cli.fixture import SALES
from tests.run.test_discovery import POSTCODES
from tests.ui.explore_space import PAGES, SALES_ROWS, explore_space
from tests.ui.large_space import LIMITS, Query
from tests.ui.space import Page, page_text, read

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from fryer.ui.explore import Explorable

REFUSED = "the query needs more memory than a session is given"


@pytest.fixture(scope="module")
def space(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return explore_space(folder=tmp_path_factory.mktemp("explore_page"))


@pytest.fixture
def explorable(space: Path) -> Explorable:
    found = explorable_of(root=space, datasets=DATASETS, limits=LIMITS)
    assert found is not None
    return found


def _refuse(*_: object, **__: object) -> object:
    raise QueryRefusedError(REFUSED)


def _opened(*, explorable: Explorable, query: Query) -> Opened:
    opened = opened_of(
        explorable=explorable,
        asset=asset_picker(explorable=explorable, params=query),
        params=query,
    )
    assert opened is not None
    return opened


def _page(
    *,
    explorable: Explorable | None,
    asked: Mapping[str, list[str]],
    brush: Mapping[str, object] | None = None,
) -> str:
    # The page as its cells draw it, each from the one before
    query = Query(asked)
    asset = asset_picker(explorable=explorable, params=query)
    opened = opened_of(explorable=explorable, asset=asset, params=query)
    filters = filter_controls(opened=opened, params=query)
    # Read from the module, so a test can offer no chart
    chart = explore_page.chart_picker(opened=opened, params=query)
    sort = sort_of(opened=opened, params=query)
    narrowed = narrowed_of(opened=opened, filters=filters, chart=chart)
    drawn = chart_of(narrowed=narrowed)
    # A brush as Vega gives its span, which a browser alone draws
    brushed = (
        brushed_of(narrowed=narrowed, drawn=drawn)
        if brush is None
        else kept_of(narrowed=narrowed, selected=brush)
    )
    page = rows_picker(brushed=brushed, params=query)
    return read(
        drawn=explore_page.explore_page(
            explorable=explorable,
            asset=asset,
            opened=opened,
            filters=filters,
            chart=chart,
            narrowed=narrowed,
            drawn=drawn,
            brushed=brushed,
            mapped=map_of(opened=opened, brushed=brushed),
            sort=sort,
            page=page,
        )
    )


def test_the_page_runs_as_marimo_runs_it(
    space: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # With no asset asked, the first offered, charted and mapped
    text = page_text(page=Page.EXPLORE, root=space, monkeypatch=monkeypatch)

    assert f"{SALES_ROWS} of the {SALES_ROWS} rows are kept." in text
    assert f"{SALES_ROWS} of the {SALES_ROWS} rows are placed by their" in text
    assert "Rows by price" in text


def test_nothing_is_explored_before_a_snapshot() -> None:
    assert "No snapshot is published yet" in _page(explorable=None, asked={})


def test_nothing_is_explored_where_no_table_may_be_shown(
    explorable: Explorable,
) -> None:
    text = _page(explorable=replace(explorable, shown={}), asked={})

    assert "No table readers see" in text


def test_the_asset_is_picked_from_the_address(explorable: Explorable) -> None:
    picker = asset_picker(explorable=explorable, params=Query({ASSET: [POSTCODES]}))

    assert picker is not None
    assert picker.value == POSTCODES


def test_an_asset_not_offered_picks_the_first(explorable: Explorable) -> None:
    picker = asset_picker(explorable=explorable, params=Query({ASSET: ["nothing"]}))

    assert picker is not None
    assert picker.value == SALES


def test_another_asset_picked_keeps_only_the_page_s_file() -> None:
    query = Query({FILE: ["explore.py"], ASSET: [SALES], "price.from": ["1"]})

    picked(params=query, asset=REGIONS)

    assert query.values == {FILE: ["explore.py"], ASSET: [REGIONS]}


def test_what_the_address_asks_is_split_into_controls_and_the_rest(
    explorable: Explorable,
) -> None:
    query = Query(
        {ASSET: [SALES], "price.from": ["200000"], "price.below": ["1000000"]}
    )

    opened = _opened(explorable=explorable, query=query)

    assert opened.rows == SALES_ROWS
    assert opened.controlled == {"price.from": ("200000",)}
    assert opened.fixed == (
        Condition(column="price", operator=Operator.BELOW, values=(1_000_000,)),
    )
    assert opened.refused is None


# One a control shows, and one no control does
@pytest.mark.parametrize("name", ["price.from", "price.below"])
def test_a_condition_the_asset_cannot_answer_refuses_the_rows(
    explorable: Explorable, name: str
) -> None:
    text = _page(explorable=explorable, asked={ASSET: [SALES], name: ["a"]})

    assert "price holds i64 values, and ['a'] is not one" in text
    assert "rows are kept" not in text


def test_a_control_s_value_refused_from_the_address_is_shown_and_can_be_changed(
    explorable: Explorable,
) -> None:
    query = Query({ASSET: [SALES], "price.from": ["cheap"]})
    opened = _opened(explorable=explorable, query=query)
    filters = filter_controls(opened=opened, params=query)
    assert filters is not None
    assert filters["price.from"].value == "cheap"
    refused = narrowed_of(opened=opened, filters=filters, chart=None)
    assert refused is not None
    assert refused.refused is not None
    assert "cheap" in refused.refused

    # marimo runs again only the narrowed cell once a control is changed
    changed = narrowed_of(
        opened=opened,
        filters=mo.ui.dictionary({"price.from": mo.ui.text(value="1")}),
        chart=None,
    )

    assert changed is not None
    assert changed.refused is None
    assert changed.relation is not None


def test_a_control_of_one_value_given_two_refuses_the_rows(
    explorable: Explorable,
) -> None:
    opened = _opened(
        explorable=explorable,
        query=Query({ASSET: [SALES], "price.from": ["1", "2"]}),
    )

    assert opened.controlled == {}
    assert opened.refused == "price.from takes one value, not 2"


def test_the_rest_of_the_address_is_applied_and_said(explorable: Explorable) -> None:
    text = _page(
        explorable=explorable, asked={ASSET: [SALES], "price.below": ["200000"]}
    )

    assert "The address also asks <code>price.below=200000</code>" in text
    assert f"of the {SALES_ROWS} rows are kept." in text
    assert f"{SALES_ROWS} of the {SALES_ROWS} rows are kept." not in text


def test_each_control_starts_at_what_the_address_asked(explorable: Explorable) -> None:
    query = Query(
        {
            ASSET: [SALES],
            "town_city.contains": ["sample"],
            "property_type.in": ["terraced", "castle"],
        }
    )
    opened = _opened(explorable=explorable, query=query)
    truth = Filter(column="new", operator=Operator.EQUALS, choices=TRUTHS)
    # A truth the declaration does not name is offered too, as asked
    opened = replace(
        opened,
        explored=replace(opened.explored, filters=(*opened.explored.filters, truth)),
        controlled={**opened.controlled, truth.name: ("maybe",)},
    )

    filters = filter_controls(opened=opened, params=query)

    assert filters is not None
    assert filters["town_city.contains"].value == "sample"
    # A value the declaration does not name is offered, as asked
    assert filters["property_type.in"].value == ["terraced", "castle"]
    assert filters["new.equals"].value == "maybe"
    assert EITHER in read(drawn=mo.Html(filters["new.equals"].text))


def test_an_asked_value_named_like_either_leaves_either_to_clear_it(
    explorable: Explorable,
) -> None:
    query = Query({ASSET: [SALES]})
    opened = _opened(explorable=explorable, query=query)
    truth = Filter(column="new", operator=Operator.EQUALS, choices=TRUTHS)
    opened = replace(
        opened,
        explored=replace(opened.explored, filters=(*opened.explored.filters, truth)),
        controlled={**opened.controlled, truth.name: (EITHER,)},
    )

    filters = filter_controls(opened=opened, params=query)

    assert filters is not None
    control = filters["new.equals"]
    assert isinstance(control, mo.ui.dropdown)
    assert control.value == EITHER
    assert control.options[EITHER] == ""


def test_a_change_to_the_filters_is_written_back_from_the_first_page() -> None:
    query = Query({"price.from": ["1"], "street.contains": ["x"], PAGE: ["3"]})

    set_filters(
        params=query,
        values={"price.from": " 5 ", "street.contains": "", "kind.in": ["a", "b"]},
    )

    assert query.values == {"price.from": ["5"], "kind.in": ["a", "b"]}


@pytest.mark.parametrize(
    ("value", "texts"),
    [("x", ("x",)), ("  ", ()), (["a", "b"], ("a", "b")), ([], ()), (None, ())],
)
def test_a_control_s_value_is_read_as_the_address_writes_it(
    value: object, texts: tuple[str, ...]
) -> None:
    assert texts_of(value=value) == texts


def test_the_chart_is_picked_from_the_address(explorable: Explorable) -> None:
    query = Query({ASSET: [SALES], CHART: ["date"]})

    chart = chart_picker(
        opened=_opened(explorable=explorable, query=query), params=query
    )

    assert chart is not None
    assert chart.value == "date"


def test_an_asset_with_nothing_to_chart_says_so(
    explorable: Explorable, monkeypatch: pytest.MonkeyPatch
) -> None:
    query = Query({ASSET: [SALES]})
    opened = _opened(explorable=explorable, query=query)
    bare = replace(opened, explored=replace(opened.explored, chartables=()))

    assert chart_picker(opened=bare, params=query) is None
    monkeypatch.setattr(explore_page, "chart_picker", lambda **_: None)
    assert "No column of the asset is charted." in _page(
        explorable=explorable, asked={ASSET: [SALES]}
    )


def test_a_chart_of_no_value_says_so(explorable: Explorable) -> None:
    text = _page(
        explorable=explorable, asked={ASSET: [SALES], "price.from": ["99999999"]}
    )

    assert "The rows the filters keep hold no value to chart." in text
    assert f"0 of the {SALES_ROWS} rows are kept." in text


def test_a_chart_refused_leaves_the_rows(
    explorable: Explorable, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(explore_page, "charted_of", _refuse)

    text = _page(explorable=explorable, asked={ASSET: [SALES]})

    assert REFUSED in text
    assert f"{SALES_ROWS} of the {SALES_ROWS} rows are kept." in text


def test_a_filter_s_value_the_column_cannot_hold_refuses_the_rows(
    explorable: Explorable,
) -> None:
    query = Query({ASSET: [SALES]})
    narrowed = narrowed_of(
        opened=_opened(explorable=explorable, query=query),
        filters=mo.ui.dictionary({"price.from": mo.ui.text(value="cheap")}),
        chart=None,
    )

    assert narrowed is not None
    assert narrowed.relation is None
    assert narrowed.refused is not None
    assert "cheap" in narrowed.refused


def test_a_brush_narrows_the_rows(explorable: Explorable) -> None:
    text = _page(
        explorable=explorable,
        asked={ASSET: [SALES]},
        brush={"band_bottom": [0, 1]},
    )

    assert f"{SALES_ROWS} of the {SALES_ROWS} rows are kept." not in text
    assert f"of the {SALES_ROWS} rows are kept." in text


def test_a_count_refused_refuses_the_rows_and_the_map(
    explorable: Explorable, monkeypatch: pytest.MonkeyPatch
) -> None:
    query = Query({ASSET: [SALES]})
    opened = _opened(explorable=explorable, query=query)
    narrowed = narrowed_of(
        opened=opened, filters=filter_controls(opened=opened, params=query), chart=None
    )
    monkeypatch.setattr(explore_page, "counted", _refuse)

    brushed = brushed_of(narrowed=narrowed, drawn=None)

    assert brushed == Brushed(relation=None, rows=0, refused=REFUSED)
    assert rows_picker(brushed=brushed, params=query) is None
    assert map_of(opened=opened, brushed=brushed) is None


def test_a_map_refused_says_so(
    explorable: Explorable, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(explore_page, "drawn_of", _refuse)

    text = _page(explorable=explorable, asked={ASSET: [SALES]})

    assert REFUSED in text
    assert f"{SALES_ROWS} of the {SALES_ROWS} rows are kept." in text


def test_a_page_of_rows_refused_says_so(
    explorable: Explorable, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(explore_page, "rows_page", _refuse)

    text = _page(explorable=explorable, asked={ASSET: [SALES]})

    assert REFUSED in text
    assert "rows are kept" not in text


def test_the_rows_are_sorted_and_paged_from_the_address(
    explorable: Explorable,
) -> None:
    text = _page(
        explorable=explorable,
        asked={ASSET: [SALES], SORT: ["-price"], PAGE: [str(PAGES)]},
    )

    assert f"Page, of {PAGES}" in text
    # The last page of the highest prices first holds the lowest
    assert "132500" in text
    assert "1800000" not in text.partition("Rows\n")[2].partition("Licence")[0]


def test_shapes_are_neither_sorted_nor_shown_and_not_mapped_without_a_postcode(
    explorable: Explorable,
) -> None:
    query = Query({ASSET: [REGIONS]})
    opened = _opened(explorable=explorable, query=query)

    assert "geometry" not in listed(opened=opened)
    text = _page(explorable=explorable, asked={ASSET: [REGIONS]})
    assert "Its shapes, in <code>geometry</code>, are not shown." in text
    assert "Where" not in text


def test_nothing_follows_an_asset_not_opened() -> None:
    query = Query({})

    assert opened_of(explorable=None, asset=None, params=query) is None
    assert filter_controls(opened=None, params=query) is None
    assert chart_picker(opened=None, params=query) is None
    assert sort_of(opened=None, params=query) is None
    assert narrowed_of(opened=None, filters=None, chart=None) is None
    assert chart_of(narrowed=None) is None
    assert brushed_of(narrowed=None, drawn=None) is None
    assert rows_picker(brushed=None, params=query) is None
    assert map_of(opened=None, brushed=None) is None


def test_every_asset_offered_is_charted_by_each_column_and_paged(
    explorable: Explorable,
) -> None:
    for asset in explorable.shown:
        query = Query({ASSET: [asset]})
        opened = _opened(explorable=explorable, query=query)
        for each in opened.explored.chartables:
            text = _page(
                explorable=explorable, asked={ASSET: [asset], CHART: [each.column]}
            )

            assert f"{opened.rows} of the" in text
            assert "Page, of" in text
            assert "The rows the filters keep hold no value to chart." not in text

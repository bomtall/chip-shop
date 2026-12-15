from typing import TYPE_CHECKING

import pytest

from fryer.core.graph import GraphError, load_graph
from tests.core.declarations import (
    ARTICLE_PAGES,
    DATASETS,
    DERIVED,
    FEED_ITEMS,
    MINIMAL,
    MONTHLY,
    derived,
    listed,
    ranged,
    write_declaration,
    yearly,
)

if TYPE_CHECKING:
    from pathlib import Path

AREAS = MINIMAL.replace('name = "example.sales"', 'name = "example.areas"', 1)


def _write_all(*, directory: Path, texts: dict[str, str]) -> Path:
    for name, text in texts.items():
        write_declaration(directory=directory, name=name, text=text)
    return directory


def _refusal(*, directory: Path) -> str:
    with pytest.raises(GraphError) as raised:
        load_graph(directory=directory)
    return str(raised.value)


def test_the_datasets_in_the_repo_form_a_graph() -> None:
    graph = load_graph(directory=DATASETS)

    assert "land_registry.price_paid" in graph.declarations
    assert graph.inputs["land_registry.price_paid"] == ("raw.land_registry.price_paid",)


def test_a_good_graph_loads_upstream_first(tmp_path: Path) -> None:
    directory = _write_all(
        directory=tmp_path,
        texts={
            "example.sales": MINIMAL,
            "example.areas": AREAS,
            "derived.sales_by_area": DERIVED,
            "news.feed_items": FEED_ITEMS,
            "news.article_pages": ARTICLE_PAGES,
        },
    )

    graph = load_graph(directory=directory)

    assert sorted(graph.declarations) == [
        "derived.sales_by_area",
        "example.areas",
        "example.sales",
        "news.article_pages",
        "news.feed_items",
    ]
    assert graph.inputs == {
        "raw.example.areas": (),
        "example.areas": ("raw.example.areas",),
        "raw.example.sales": (),
        "example.sales": ("raw.example.sales",),
        "derived.sales_by_area": ("example.areas", "example.sales"),
        "raw.news.feed_items": (),
        "news.feed_items": ("raw.news.feed_items",),
        "raw.news.article_pages": ("news.feed_items",),
    }
    order = list(graph.inputs)
    for asset, reads in graph.inputs.items():
        assert all(order.index(read) < order.index(asset) for read in reads)


def test_a_raw_only_source_makes_no_table(tmp_path: Path) -> None:
    directory = _write_all(
        directory=tmp_path,
        texts={"news.feed_items": FEED_ITEMS, "news.article_pages": ARTICLE_PAGES},
    )

    assert "news.article_pages" not in load_graph(directory=directory).inputs


def test_an_empty_directory_is_an_empty_graph(tmp_path: Path) -> None:
    graph = load_graph(directory=tmp_path)

    assert graph.declarations == {}
    assert graph.inputs == {}


def test_reading_an_asset_nobody_declares_is_refused(tmp_path: Path) -> None:
    directory = _write_all(
        directory=tmp_path,
        texts={"example.sales": MINIMAL, "derived.sales_by_area": DERIVED},
    )

    problems = _refusal(directory=directory)

    assert problems.startswith(f"{tmp_path} does not hold a valid graph:")
    assert (
        "derived.sales_by_area reads example.areas, which no declaration makes"
        in problems
    )


def test_reading_the_raw_of_an_asset_without_a_source_is_refused(
    tmp_path: Path,
) -> None:
    directory = _write_all(
        directory=tmp_path,
        texts={
            "example.sales": MINIMAL,
            "example.areas": AREAS,
            "derived.sales_by_area": DERIVED,
            "derived.again": derived(
                name="derived.again", reads={"raw.derived.sales_by_area": "same"}
            ),
        },
    )

    assert (
        "derived.again reads raw.derived.sales_by_area, but derived.sales_by_area"
        " has no source, so no raw asset"
    ) in _refusal(directory=directory)


def test_reading_a_raw_only_source_by_its_name_says_how_to_read_it(
    tmp_path: Path,
) -> None:
    directory = _write_all(
        directory=tmp_path,
        texts={
            "news.feed_items": FEED_ITEMS,
            "news.article_pages": ARTICLE_PAGES,
            "derived.pages": derived(
                name="derived.pages", reads={"news.article_pages": "same"}
            ),
        },
    )

    assert (
        "derived.pages reads news.article_pages, which keeps raw only:"
        " read raw.news.article_pages"
    ) in _refusal(directory=directory)


def test_a_missing_read_and_a_cycle_are_listed_together(tmp_path: Path) -> None:
    directory = _write_all(
        directory=tmp_path,
        texts={
            "derived.first": derived(
                name="derived.first",
                reads={"derived.second": "same", "example.absent": "same"},
            ),
            "derived.second": derived(
                name="derived.second", reads={"derived.first": "same"}
            ),
        },
    )

    problems = _refusal(directory=directory)

    assert "derived.first reads example.absent, which no declaration makes" in problems
    assert "a cycle: derived.first reads derived.second reads derived.first" in problems


def test_a_cycle_is_refused_and_named(tmp_path: Path) -> None:
    directory = _write_all(
        directory=tmp_path,
        texts={
            "derived.first": derived(
                name="derived.first", reads={"derived.second": "same"}
            ),
            "derived.second": derived(
                name="derived.second", reads={"derived.third": "same"}
            ),
            "derived.third": derived(
                name="derived.third", reads={"derived.first": "same"}
            ),
        },
    )

    assert (
        "the declarations read in a cycle: derived.first reads derived.second"
        " reads derived.third reads derived.first"
    ) in _refusal(directory=directory)


def test_an_asset_reading_itself_is_a_cycle(tmp_path: Path) -> None:
    directory = _write_all(
        directory=tmp_path,
        texts={
            "derived.own": derived(name="derived.own", reads={"derived.own": "same"})
        },
    )

    assert "a cycle: derived.own reads derived.own" in _refusal(directory=directory)


def test_a_cycle_through_a_dependent_fetch_is_refused(tmp_path: Path) -> None:
    # The pages are fetched from URLs in a table that is built from the pages
    pages = ARTICLE_PAGES.replace(
        '"news.feed_items" = "same"', '"derived.links" = "same"', 1
    )
    directory = _write_all(
        directory=tmp_path,
        texts={
            "news.article_pages": pages,
            "derived.links": derived(
                name="derived.links", reads={"raw.news.article_pages": "same"}
            ),
        },
    )

    assert (
        "a cycle: derived.links reads raw.news.article_pages reads derived.links"
        in _refusal(directory=directory)
    )


def test_a_bad_file_lists_its_errors_under_it(tmp_path: Path) -> None:
    text = MINIMAL.replace('licence = "OGL-3.0"\n', "", 1)
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    problems = _refusal(directory=tmp_path)

    assert f"\n  {path}:\n    licence: Field required" in problems


def test_every_bad_file_is_listed_at_once(tmp_path: Path) -> None:
    write_declaration(directory=tmp_path, name="example.sales", text="not toml [")
    write_declaration(directory=tmp_path, name="example.areas", text=MINIMAL)
    (tmp_path / "news.feed_items.toml").write_bytes(b"\xff\xfe not text")
    (tmp_path / "news.gone.toml").symlink_to(tmp_path / "nowhere.toml")
    (tmp_path / "notes.txt").write_text("a note", encoding="utf-8")
    (tmp_path / "old").mkdir()

    problems = _refusal(directory=tmp_path)

    assert "example.sales.toml: not valid TOML" in problems
    assert "news.feed_items.toml: not readable as UTF-8 text" in problems
    assert "news.gone.toml: not readable as UTF-8 text" in problems
    assert "a declaration file is named after its asset" in problems
    assert "notes.txt is not a .toml declaration" in problems
    assert "old is not a .toml declaration" in problems


@pytest.mark.parametrize(
    ("upstream", "text"),
    [
        ("example.sales", yearly(name="example.sales", start="2020")),
        (
            "example.areas",
            listed(
                name="example.areas", keys='kind = "static"\nvalues = ["2011", "2021"]'
            ),
        ),
    ],
    ids=["yearly", "static"],
)
def test_a_rollup_of_what_is_not_below_a_year_is_refused(
    tmp_path: Path, upstream: str, text: str
) -> None:
    directory = _write_all(
        directory=tmp_path,
        texts={
            upstream: text,
            "derived.yearly": derived(
                name="derived.yearly", reads={upstream: "rollup"}
            ),
        },
    )

    assert (
        f"derived.yearly rolls up {upstream} to years, but {upstream} is not keyed"
        " by quarter, month or day"
    ) in _refusal(directory=directory)


@pytest.mark.parametrize(
    ("reads", "expected"),
    [
        (
            {"example.crimes": "same", "example.sales": "same"},
            (
                "derived.both gets month keys from example.crimes but year keys from"
                " example.sales, so no key is in both"
            ),
        ),
        (
            {"example.quarters": "rollup", "example.crimes": "same"},
            (
                "derived.both gets month keys from example.crimes but year keys from"
                " example.quarters, so no key is in both"
            ),
        ),
    ],
    ids=["same and same", "same and rollup"],
)
def test_reads_with_different_steps_are_refused(
    tmp_path: Path, reads: dict[str, str], expected: str
) -> None:
    directory = _write_all(
        directory=tmp_path,
        texts={
            "example.sales": yearly(name="example.sales", start="2020"),
            "example.crimes": MONTHLY,
            "example.quarters": ranged(
                name="example.quarters", step="quarter", start="2020-Q1", lag_steps=0
            ),
            "derived.both": derived(name="derived.both", reads=reads),
        },
    )

    assert expected in _refusal(directory=directory)


def test_a_static_input_beside_a_range_loads(tmp_path: Path) -> None:
    areas = listed(
        name="example.areas", keys='kind = "static"\nvalues = ["2020", "2021"]'
    )
    directory = _write_all(
        directory=tmp_path,
        texts={
            "example.sales": MINIMAL,
            "example.areas": areas,
            "derived.sales_by_area": DERIVED.replace('"latest"', '"same"', 1),
        },
    )

    assert "derived.sales_by_area" in load_graph(directory=directory).declarations


def test_every_key_problem_is_listed_at_once(tmp_path: Path) -> None:
    directory = _write_all(
        directory=tmp_path,
        texts={
            "example.sales": yearly(name="example.sales", start="2020"),
            "derived.first": derived(
                name="derived.first", reads={"example.sales": "rollup"}
            ),
            "derived.second": derived(
                name="derived.second", reads={"example.sales": "rollup"}
            ),
        },
    )

    problems = _refusal(directory=directory)

    assert "derived.first rolls up example.sales" in problems
    assert "derived.second rolls up example.sales" in problems


def test_a_same_read_of_an_all_key_beside_years_is_refused(tmp_path: Path) -> None:
    directory = _write_all(
        directory=tmp_path,
        texts={
            "example.sales": yearly(name="example.sales", start="2020"),
            "derived.summary": derived(
                name="derived.summary", reads={"example.sales": "all"}
            ),
            "derived.mixed": derived(
                name="derived.mixed",
                reads={"derived.summary": "same", "example.sales": "same"},
            ),
        },
    )

    assert (
        "derived.mixed gets the one key all from derived.summary but year keys from"
        " example.sales, so no key is in both"
    ) in _refusal(directory=directory)

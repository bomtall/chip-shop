import importlib.util
import sys
from typing import TYPE_CHECKING

import pytest

from fryer.cli.checkout import CONSOLE
from fryer.cli.commands import GRAPH_PAGE
from fryer.ui.graph_page import graph_page, label, mermaid
from fryer.ui.root import ConsoleArgumentError, console_root
from tests.store.sample_export import SECOND
from tests.ui.space import sample_space
from tests.ui.test_data_graph import GRAPH, RAW_HASH, SALES_HASH

if TYPE_CHECKING:
    from pathlib import Path


def test_each_node_is_drawn_with_its_name_and_short_hash() -> None:
    assert mermaid(graph=GRAPH) == (
        "flowchart LR\n"
        f'    n0["land_registry.price_paid · {SALES_HASH[:12]}"]\n'
        f'    n1["raw.land_registry.price_paid · {RAW_HASH[:12]}"]\n'
        "    n1 --> n0"
    )


def test_the_page_shows_every_asset_by_name_and_full_hash(tmp_path: Path) -> None:
    text = graph_page(root=sample_space(folder=tmp_path)).text

    assert SECOND in text
    for node in GRAPH.nodes:
        assert label(node=node) in text
        assert node.content_hash in text


def test_the_page_of_a_space_never_published_in_says_so(tmp_path: Path) -> None:
    text = graph_page(root=tmp_path / "open").text

    assert "No run has published a snapshot yet" in text


def test_the_console_page_shows_the_graph_of_the_tree_it_is_given(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The app as marimo runs it, with the arguments fryer ui gives it
    root = sample_space(folder=tmp_path)
    monkeypatch.setattr(sys, "argv", [GRAPH_PAGE, "--root", str(root)])
    spec = importlib.util.spec_from_file_location("graph", CONSOLE / GRAPH_PAGE)
    assert spec is not None
    assert spec.loader is not None
    page = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(page)

    outputs, _ = page.app.run()

    text = outputs[-1].text
    for node in GRAPH.nodes:
        assert label(node=node) in text


def test_a_page_reads_the_tree_fryer_ui_names(tmp_path: Path) -> None:
    assert console_root(args={"root": str(tmp_path)}) == tmp_path


@pytest.mark.parametrize("given", [{}, {"root": 2024}])
def test_a_page_given_no_tree_is_refused(given: dict[str, object]) -> None:
    with pytest.raises(ConsoleArgumentError) as raised:
        console_root(args=given)

    assert "--root" in str(raised.value)

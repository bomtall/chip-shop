from typing import TYPE_CHECKING

from fryer.cli.checkout import DATASETS
from fryer.ui.promotion_page import promotion_page
from tests.store.sample_export import SALES
from tests.ui.promotion_rows import ALIASED, ENDED, FOURTH, PROMOTED, REASON, WAITING
from tests.ui.space import Page, page_text, read
from tests.ui.test_promotion import promotion_space

if TYPE_CHECKING:
    from pathlib import Path

    import pytest


def test_the_page_shows_each_asset_as_promotion_left_it(tmp_path: Path) -> None:
    text = read(
        drawn=promotion_page(root=promotion_space(folder=tmp_path), datasets=DATASETS)
    )

    for asset in (ALIASED, ENDED, PROMOTED, WAITING, SALES):
        assert asset in text
    for state in ("aliased", "hold ended", "promoted", "waiting", "held"):
        assert f"<td>{state}</td>" in text
    assert FOURTH in text
    assert "not yet" in text


def test_the_page_says_why_each_held_asset_is_held_and_its_proof_level(
    tmp_path: Path,
) -> None:
    text = read(
        drawn=promotion_page(root=promotion_space(folder=tmp_path), datasets=DATASETS)
    )

    # Sales is declared in the checkout, at the default level; the others not
    assert "Why each is held" in text
    assert REASON in text
    assert "<td>full</td>" in text
    assert "not declared" in text


def test_the_page_shows_the_proof_level_each_decision_was_made_under(
    tmp_path: Path,
) -> None:
    text = read(
        drawn=promotion_page(root=promotion_space(folder=tmp_path), datasets=DATASETS)
    )

    assert "Proof level decided under" in text
    # Sales was held under keys:2, and is declared at full now
    assert "<td>keys:2</td><td>full</td>" in text
    # The end of a hold decided nothing
    assert "<td>none recorded</td>" in text


def test_a_space_with_nothing_held_shows_no_reasons(tmp_path: Path) -> None:
    text = read(drawn=promotion_page(root=tmp_path / "open", datasets=DATASETS))

    assert "No asset has waited for promotion yet" in text
    assert "Why each is held" not in text


def test_the_console_page_shows_the_promotions_of_the_tree_it_is_given(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = page_text(
        page=Page.PROMOTION,
        root=promotion_space(folder=tmp_path),
        monkeypatch=monkeypatch,
    )

    assert REASON in text

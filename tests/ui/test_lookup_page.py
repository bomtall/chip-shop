from typing import TYPE_CHECKING

from fryer.ui.hash_lookup import MEANINGS, HashKind
from fryer.ui.lookup_page import ASK, hash_box, lookup_page
from tests.store.sample_export import FIRST, SALES, SALES_2024, SECOND
from tests.ui.space import Page, page_text, read, sample_space

if TYPE_CHECKING:
    from pathlib import Path

    import pytest


def test_a_hash_is_explained_by_what_it_is_and_where_it_appears(
    tmp_path: Path,
) -> None:
    text = read(
        drawn=lookup_page(root=sample_space(folder=tmp_path), asked=SALES_2024[:12])
    )

    assert SALES_2024 in text
    assert MEANINGS[HashKind.CONTENT_HASH] in text
    assert f"what readers see of {SALES} 2024" in text


def test_an_ambiguous_prefix_lists_each_hash_it_begins(tmp_path: Path) -> None:
    text = read(
        drawn=lookup_page(root=sample_space(folder=tmp_path), asked="sample-run")
    )

    assert "That begins 2 hashes" in text
    assert FIRST in text
    assert SECOND in text


def test_an_unknown_hash_is_said_to_be_unknown(tmp_path: Path) -> None:
    text = read(drawn=lookup_page(root=sample_space(folder=tmp_path), asked="f" * 64))

    assert "Nothing in the ledger export begins with that" in text


def test_the_console_page_asks_for_a_hash_before_one_is_pasted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = page_text(
        page=Page.LOOKUP, root=sample_space(folder=tmp_path), monkeypatch=monkeypatch
    )

    assert ASK in text
    assert hash_box().value == ""

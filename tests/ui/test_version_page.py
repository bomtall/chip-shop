from typing import TYPE_CHECKING

from fryer.ui.version_page import key_picker, version_page
from tests.ui.promotion_rows import ALIASED, KEY
from tests.ui.space import Page, page_text, read
from tests.ui.test_promotion import promotion_space
from tests.ui.test_versions import SALES_2025_KEY, SALES_2025_VERSIONS

if TYPE_CHECKING:
    from pathlib import Path

    import pytest


def test_the_page_shows_each_version_of_a_key_with_its_hashes_and_run(
    tmp_path: Path,
) -> None:
    text = read(
        drawn=version_page(root=promotion_space(folder=tmp_path), ref=SALES_2025_KEY)
    )

    for each in SALES_2025_VERSIONS:
        assert each.run in text
        assert each.content_hash in text
        assert each.data_id in text
        assert f"<td>{each.status}</td>" in text
    assert "<td>code, inputs</td>" in text
    assert "2026-11-03T02:00:00Z" in text


def test_the_picker_offers_every_versioned_key_and_picks_the_first(
    tmp_path: Path,
) -> None:
    picker = key_picker(root=promotion_space(folder=tmp_path))

    assert f"{SALES_2025_KEY.asset} {SALES_2025_KEY.key}" in picker.options
    assert picker.value.asset == ALIASED
    assert picker.value.key == KEY


def test_a_space_with_no_version_offers_no_key_and_says_so(tmp_path: Path) -> None:
    picker = key_picker(root=tmp_path / "open")

    assert picker.options == {}
    assert "No version of any key" in read(
        drawn=version_page(root=tmp_path, ref=picker.value)
    )


def test_the_console_page_shows_the_first_key_of_the_tree_it_is_given(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = page_text(
        page=Page.VERSION,
        root=promotion_space(folder=tmp_path),
        monkeypatch=monkeypatch,
    )

    assert f"Versions of <code>{ALIASED} {KEY}</code>" in text

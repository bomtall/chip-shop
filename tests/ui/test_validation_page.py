import html
from typing import TYPE_CHECKING

import marimo as mo
import pytest

from fryer.run.alert import release
from fryer.ui.validation import FailingCheck, HeldView
from fryer.ui.validation_page import validation_markdown, validation_page
from fryer.validate.validator import ValidatorName
from tests.ui.held import WAIVED, held_space
from tests.ui.space import Page, page_text, read
from tests.ui.test_validation import HELD_KEY, VIEW

if TYPE_CHECKING:
    from pathlib import Path


def shown(*, views: tuple[HeldView, ...]) -> str:
    # As the page draws it
    return read(drawn=mo.md(validation_markdown(views=views)))


def row(*, cells: tuple[str, ...]) -> str:
    return "".join(f"<td>{cell}</td>" for cell in cells)


def test_a_held_key_shows_each_check_measured_against_expected() -> None:
    text = validation_markdown(views=(VIEW,))
    drawn = shown(views=(VIEW,))

    assert "<code>land_registry.price_paid</code> 2025</h2>" in drawn
    assert f"<code>{HELD_KEY.content_hash}</code>" in text
    assert (
        row(
            cells=(
                "row_count_bounds",
                "410000",
                "between 500000 and 2000000 rows",
                "holds it",
            )
        )
        in drawn
    )
    assert (
        row(
            cells=(
                "value_range of price",
                "-5.0 to 275000.0",
                "from 0 to inf",
                "waived",
            )
        )
        in drawn
    )


def test_a_held_key_shows_the_waiver_entry_that_would_release_it() -> None:
    given = VIEW.failing[0].release

    text = validation_markdown(views=(VIEW,))

    assert given.says in shown(views=(VIEW,))
    assert "\n".join(["```toml", *given.entry, "```"]) in text


@pytest.mark.parametrize(
    ("validator", "measured"),
    [(ValidatorName.RAW_NOT_HTML, "an HTML page"), (ValidatorName.MEAN, None)],
)
def test_a_check_no_waiver_releases_says_why_and_gives_no_entry(
    validator: ValidatorName, measured: str | None
) -> None:
    check = VIEW.failing[0].check.model_copy(
        update={"validator": validator, "measured": measured}
    )
    view = VIEW.model_copy(
        update={
            "failing": (
                FailingCheck(check=check, release=release(held=HELD_KEY, check=check)),
            )
        }
    )

    drawn = shown(views=(view,))

    assert f"No waiver releases {validator}" in drawn
    assert "<pre>" not in drawn
    assert row(cells=(validator, measured or "nothing")) in drawn


def test_a_check_name_in_a_release_line_shows_as_written() -> None:
    check = VIEW.failing[0].check.model_copy(update={"column_name": "<b>pcd</b>"})
    failing = FailingCheck(check=check, release=release(held=HELD_KEY, check=check))

    drawn = mo.md(
        validation_markdown(views=(VIEW.model_copy(update={"failing": (failing,)}),))
    ).text

    assert "<b>" not in drawn
    assert failing.release.says in html.unescape(drawn)


def test_a_space_with_nothing_held_says_so() -> None:
    assert "No key is held" in validation_markdown(views=())


def test_the_page_reads_the_held_keys_of_the_tree_it_is_given(
    tmp_path: Path,
) -> None:
    text = read(drawn=validation_page(root=held_space(folder=tmp_path)))

    assert HELD_KEY.content_hash in text
    assert "<td>holds it</td>" in text
    assert f"<td>{WAIVED.measured}</td>" in text


def test_the_console_page_shows_the_holds_of_the_tree_it_is_given(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = page_text(
        page=Page.VALIDATION, root=held_space(folder=tmp_path), monkeypatch=monkeypatch
    )

    assert "<td>waived</td>" in text
    assert VIEW.failing[0].release.says in text

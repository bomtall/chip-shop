import html

import marimo as mo
import pytest

from fryer.ui.html import code, html_table, shown

# A table's bar, markup a browser would run, and Markdown and math marimo
# would draw
WRITTEN = [
    "D | S | T",
    "pcd, <img src=x onerror=alert(1)>, oa21_cd",
    "*a* _b_ `c` [x](y) $x$ \\(y\\) # 1. - &amp;",
]


@pytest.mark.parametrize("text", WRITTEN)
@pytest.mark.parametrize("draw", [mo.md, mo.Html])
def test_text_is_drawn_as_written_whether_read_as_markdown_or_html(
    text: str, draw: type[mo.Html]
) -> None:
    drawn = draw(f"{shown(text=text)} {code(text=text)}").text

    assert "<img" not in drawn
    assert "<em>" not in drawn
    assert drawn.count("<code>") == 1
    assert "arithmatex" not in drawn
    assert "<a " not in drawn
    assert f"{text} <code>{text}</code>" in html.unescape(drawn)


@pytest.mark.parametrize("text", WRITTEN)
def test_a_table_cell_is_text_and_holds_what_ends_a_row(text: str) -> None:
    drawn = mo.md(html_table(header=(text,), rows=[(text, "line one\nline two")]))

    assert "<img" not in drawn.text
    assert "<em>" not in drawn.text
    assert f"<th>{text}</th>" in html.unescape(drawn.text)
    assert f"<td>{text}</td><td>line one<br>line two</td>" in html.unescape(drawn.text)


def test_letters_digits_and_spaces_are_written_as_they_are() -> None:
    assert shown(text="Price paid 2025") == "Price paid 2025"

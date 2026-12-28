from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence


def shown(*, text: str) -> str:
    # What a page shows of the ledger can hold what a source answered, a
    # column name or a parser's error, so markup, Markdown and math in it must
    # show as written, in mo.md or mo.Html alike: every mark is written as its
    # character reference, which neither parses, and a line break as <br>,
    # so it cannot end a table's row early
    return "<br>".join(
        "".join(
            each if each.isalnum() or each == " " else f"&#{ord(each)};"
            for each in line
        )
        for line in text.split("\n")
    )


def code(*, text: str) -> str:
    # A hash, a run id or a name, drawn as code; raw HTML, so its marks stay
    # character references, which Markdown's backticks would show as written
    return f"<code>{shown(text=text)}</code>"


def html_table(*, header: Sequence[str], rows: Sequence[Sequence[str]]) -> str:
    # Every cell is text, shown as written; a page with nothing to list says
    # so in its own words
    head = _row(tag="th", cells=header)
    body = "".join(_row(tag="td", cells=row) for row in rows)
    return f"<table><thead>{head}</thead><tbody>{body}</tbody></table>"


def _row(*, tag: str, cells: Sequence[str]) -> str:
    return (
        "<tr>"
        + "".join(f"<{tag}>{shown(text=cell)}</{tag}>" for cell in cells)
        + "</tr>"
    )

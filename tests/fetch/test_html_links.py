from fryer.fetch.html_links import Link, links_in


def test_each_link_is_read_with_its_text_as_a_person_reads_it() -> None:
    html = (
        '<p>See <a href="/files/a.csv">Monthly A&amp;E\n  <strong>May</strong>'
        " 2026&#160;(CSV)</a> and"
        ' <a href="https://example.org/b.xls">the spreadsheet</a>.</p>'
    )

    assert links_in(html=html) == [
        Link(href="/files/a.csv", text="Monthly A&E May 2026 (CSV)"),
        Link(href="https://example.org/b.xls", text="the spreadsheet"),
    ]


def test_an_anchor_without_an_href_is_no_link() -> None:
    html = '<a name="top">Top</a><h3>May</h3><a href="a.csv">May</a>'

    assert links_in(html=html) == [Link(href="a.csv", text="May")]


def test_text_outside_a_link_is_not_its_text() -> None:
    html = '<li>Before <a href="a.csv">May</a> after</li><li>More</li>'

    assert links_in(html=html) == [Link(href="a.csv", text="May")]


def test_html_written_carelessly_is_read_as_a_browser_reads_it() -> None:
    # Unclosed elements, upper case and a stray end tag, and a link left open
    # at the end, which has no text that ends and so is no link
    html = '<P>Files<UL><LI><A HREF="a.csv">May</A></b><LI><a href="b.csv">June'

    assert links_in(html=html) == [Link(href="a.csv", text="May")]


def test_a_page_of_no_links_has_none() -> None:
    assert links_in(html="<p>Nothing published yet</p>") == []

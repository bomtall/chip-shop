from fryer.fetch.html_links import Link, links_in


def test_each_link_is_read_with_its_text_as_a_person_reads_it() -> None:
    html = (
        '<p>See <a href="/files/a.csv">Monthly A&amp;E\n  <strong>May</strong>'
        " 2026&#160;(CSV)</a> and"
        ' <a href="https://example.org/b.xls">the spreadsheet</a>.</p>'
    )

    assert links_in(html=html) == [
        Link(href="/files/a.csv", text="Monthly A&E May 2026 (CSV)", heading=""),
        Link(href="https://example.org/b.xls", text="the spreadsheet", heading=""),
    ]


def test_an_anchor_without_an_href_is_no_link() -> None:
    html = '<a name="top">Top</a><h3>May</h3><a href="a.csv">May</a>'

    assert links_in(html=html) == [Link(href="a.csv", text="May", heading="May")]


def test_text_outside_a_link_is_not_its_text() -> None:
    html = '<li>Before <a href="a.csv">May</a> after</li><li>More</li>'

    assert links_in(html=html) == [Link(href="a.csv", text="May", heading="")]


def test_html_written_carelessly_is_read_as_a_browser_reads_it() -> None:
    # Unclosed elements, upper case and a stray end tag, and a link left open
    # at the end, whose text runs to the end
    html = '<P>Files<UL><LI><A HREF="a.csv">May</A></b><LI><a href="b.csv">June'

    assert links_in(html=html) == [
        Link(href="a.csv", text="May", heading=""),
        Link(href="b.csv", text="June", heading=""),
    ]


def test_a_link_left_open_ends_where_the_next_starts() -> None:
    # As a browser closes it, rather than drop it, and an anchor without an
    # href ends it too
    html = (
        '<a href="a.csv">May 2026<a href="b.csv">June 2026</a>'
        '<a href="c.csv">July 2026<a name="top">Top</a>'
    )

    assert links_in(html=html) == [
        Link(href="a.csv", text="May 2026", heading=""),
        Link(href="b.csv", text="June 2026", heading=""),
        Link(href="c.csv", text="July 2026", heading=""),
    ]


def test_a_page_of_no_links_has_none() -> None:
    assert links_in(html="<p>Nothing published yet</p>") == []


def test_a_link_is_read_under_the_last_heading_before_it() -> None:
    # Its text as a person reads it, a heading's markup and all
    html = (
        "<h2>Files</h2><p>Intro</p>"
        "<h4><strong>Quarter 1 (revised 23&#160;May\n 2017</strong><strong>)</strong>"
        '</h4><p><a href="q1.csv">Quarter 1</a></p>'
        '<h4>Quarter 2</h4><p><a href="q2.csv">Quarter 2</a></p>'
    )

    assert links_in(html=html) == [
        Link(
            href="q1.csv", text="Quarter 1", heading="Quarter 1 (revised 23 May 2017)"
        ),
        Link(href="q2.csv", text="Quarter 2", heading="Quarter 2"),
    ]


def test_a_link_within_a_heading_is_read_under_the_heading_before() -> None:
    # As a page may put its links in a heading of its own, the heading's text
    # being its links' once it ends
    html = (
        '<h4>Quarter 1</h4><h5><a href="q1-revised.csv">Revised</a></h5>'
        '<h5>Superseded: <a href="q1.csv">First</a></h5>'
        '<p><a href="notes.pdf">Notes</a></p>'
    )

    assert links_in(html=html) == [
        Link(href="q1-revised.csv", text="Revised", heading="Quarter 1"),
        Link(href="q1.csv", text="First", heading="Revised"),
        Link(href="notes.pdf", text="Notes", heading="Superseded: First"),
    ]


def test_a_heading_left_open_ends_where_the_next_starts() -> None:
    # As a browser closes it, since no heading holds another
    html = '<h4>Quarter 1<h4>Quarter 2</h4><a href="q2.csv">Quarter 2</a>'

    assert links_in(html=html) == [
        Link(href="q2.csv", text="Quarter 2", heading="Quarter 2"),
    ]

from dataclasses import dataclass
from html.parser import HTMLParser
from typing import override

# The elements that head a part of a page, whose text a link is read under
HEADINGS = frozenset({"h1", "h2", "h3", "h4", "h5", "h6"})


@dataclass(frozen=True, kw_only=True)
class Link:
    # Where a link goes, as its page writes it, and its text as a person reads
    # it: entities decoded and white space run together; and the text of the
    # last heading the page closed before it, read alike, empty before the
    # first, as a page may say under a heading what its links are of
    href: str
    text: str
    heading: str


class _Reader(HTMLParser):
    # Every a element with an href, in page order. HTML lets no link hold
    # another, so the text of one ends where its element does, and one left
    # open ends where the next starts or the html does, as a browser reads it;
    # nor does it let one heading hold another, so a heading left open ends
    # where the next starts, and a link within a heading, as a page may put
    # its links, is read under the heading before
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.links: list[Link] = []
        self._href: str | None = None
        self._text: list[str] = []
        self._heading = ""
        self._heading_text: list[str] | None = None

    @override
    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in HEADINGS:
            self._end_heading()
            self._heading_text = []
        if tag == "a":
            self._end_link()
            self._href = dict(attrs).get("href")
            self._text = []

    @override
    def handle_data(self, data: str) -> None:
        if self._href is not None:
            self._text.append(data)
        if self._heading_text is not None:
            self._heading_text.append(data)

    @override
    def handle_endtag(self, tag: str) -> None:
        if tag == "a":
            self._end_link()
        if tag in HEADINGS:
            self._end_heading()

    @override
    def close(self) -> None:
        # After the parser hands on the text it held back
        super().close()
        self._end_link()

    def _end_link(self) -> None:
        if self._href is not None:
            text = _read(parts=self._text)
            self.links.append(Link(href=self._href, text=text, heading=self._heading))
        self._href = None

    def _end_heading(self) -> None:
        if self._heading_text is not None:
            self._heading = _read(parts=self._heading_text)
        self._heading_text = None


def _read(*, parts: list[str]) -> str:
    # Text as a person reads it, its white space run together
    return " ".join("".join(parts).split())


def links_in(*, html: str) -> list[Link]:
    # Read by the standard library's parser, which takes html as browsers
    # write it, unclosed elements and all, and never fails on it
    reader = _Reader()
    reader.feed(html)
    reader.close()
    return reader.links

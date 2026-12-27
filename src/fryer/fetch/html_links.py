from dataclasses import dataclass
from html.parser import HTMLParser
from typing import override


@dataclass(frozen=True, kw_only=True)
class Link:
    # Where a link goes, as its page writes it, and its text as a person reads
    # it: entities decoded and white space run together
    href: str
    text: str


class _Reader(HTMLParser):
    # Every a element with an href, in page order. HTML lets no link hold
    # another, so the text of one ends where its element does
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.links: list[Link] = []
        self._href: str | None = None
        self._text: list[str] = []

    @override
    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "a":
            self._href = dict(attrs).get("href")
            self._text = []

    @override
    def handle_data(self, data: str) -> None:
        if self._href is not None:
            self._text.append(data)

    @override
    def handle_endtag(self, tag: str) -> None:
        if tag != "a":
            return
        if self._href is not None:
            text = " ".join("".join(self._text).split())
            self.links.append(Link(href=self._href, text=text))
        self._href = None


def links_in(*, html: str) -> list[Link]:
    # Read by the standard library's parser, which takes html as browsers
    # write it, unclosed elements and all, and never fails on it
    reader = _Reader()
    reader.feed(html)
    reader.close()
    return reader.links

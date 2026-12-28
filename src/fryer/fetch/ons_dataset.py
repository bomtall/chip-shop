import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import parse_qs, urljoin, urlsplit

from fryer.fetch.errors import FetchError
from fryer.fetch.html_links import links_in
from fryer.fetch.named_file import WantedTable, chosen, wanted_of
from fryer.fetch.read_page import page_text

if TYPE_CHECKING:
    from fryer.core.declaration import Source
    from fryer.fetch.client import HttpClient
    from fryer.fetch.located import Located
    from fryer.fetch.probed import Probed
    from fryer.store.fetch_record import Download

# What the ONS serves a dataset's page as
PAGE_TYPES = frozenset({"text/html"})
# Every file a dataset's page links to is served at /file, named in its uri by
# its dataset's path, then its edition and its own name, as
# /file?uri=<the dataset's path>/current/dailyukflightsdataset171226.xlsx
FILE_PATH = "/file"
URI = "uri"
# What names no edition or file of its own, but this one or the one above it,
# so a uri with either would name a file outside its dataset
DOTS = frozenset({".", ".."})


@dataclass(frozen=True, kw_only=True)
class Linked:
    # A file of the dataset its page links to, by the edition and the name its
    # uri gives it, and where it is served. Each release is a new edition, or
    # a new name in the edition current, so a new url
    edition: str
    filename: str
    url: str


def fetch(
    *, client: HttpClient, source: Source, located: Located, into: Path
) -> Download:
    # The file the dataset's newest edition holds now, found through its page,
    # then fetched as one file, so what is kept is the file and not the page
    sought = wanted_of(source=source, model=WantedTable)
    url = _current(
        client=client, source=source, located=located, sought=sought, into=into
    )
    return client.download(
        url=url, source=source, media_types=frozenset({sought.media_type}), into=into
    )


def probe(*, client: HttpClient, source: Source, located: Located) -> Probed:
    # The page, for where the file is now, then the file asked after with a
    # HEAD. The page gives no size to the byte, and a probe of a url alone is
    # compared with nothing, so every run would fetch the file again; the ONS
    # sends the file's ETag, its SHA-1, which a file replaced under the same
    # name changes too
    sought = wanted_of(source=source, model=WantedTable)
    with tempfile.TemporaryDirectory() as folder:
        url = _current(
            client=client,
            source=source,
            located=located,
            sought=sought,
            into=Path(folder),
        )
    return client.probe(url=url, source=source)


def _current(
    *,
    client: HttpClient,
    source: Source,
    located: Located,
    sought: WantedTable,
    into: Path,
) -> str:
    page = located.url
    html = page_text(
        client=client, source=source, url=page, media_types=PAGE_TYPES, into=into
    )
    linked = _linked(html=html, page=page)
    if not linked:
        msg = (
            f"{page} links to no file of its dataset, at"
            f" {FILE_PATH}?{URI}=<its path>/<edition>/<file>"
        )
        raise FetchError(msg)
    # The ONS lists a dataset's editions newest first, each with its file
    newest = linked[0].edition
    return chosen(
        offered=[each for each in linked if each.edition == newest],
        wanted=sought,
        holder=f"the newest edition of {page}, {newest},",
        verb="holds",
    ).url


def _linked(*, html: str, page: str) -> list[Linked]:
    # Each file of the dataset the page links to, once, in page order. A link
    # to another dataset's file, or to an earlier version of an edition's,
    # under its previous/v<N>, is passed over, as is one that is no url. A
    # file is named by its uri, so one linked under two urls, as by http and
    # https, with a parameter more or a fragment, is one, fetched where it is
    # first linked
    dataset = urlsplit(page).path.rstrip("/") + "/"
    found: dict[str, Linked] = {}
    for link in links_in(html=html):
        try:
            url = urljoin(page, link.href)
            parts = urlsplit(url)
        except ValueError:
            continue
        uris = parse_qs(parts.query).get(URI, [])
        if parts.path != FILE_PATH or len(uris) != 1:
            continue
        (uri,) = uris
        edition, _, filename = uri.removeprefix(dataset).partition("/")
        named = uri.startswith(dataset) and edition and filename and "/" not in filename
        if named and not {edition, filename} & DOTS:
            found.setdefault(uri, Linked(edition=edition, filename=filename, url=url))
    return list(found.values())

import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import parse_qs, urljoin, urlsplit

from pydantic import Field, ValidationError

from fryer.core.sheet_layout import HEADER, SHEET
from fryer.fetch.errors import FetchError
from fryer.fetch.govuk_attachment import FILENAME_PREFIX, FILENAME_SUFFIX, Wanted
from fryer.fetch.html_links import links_in
from fryer.fetch.http_file import MEDIA_TYPE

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


class Sought(Wanted):
    # What a source says of the file its key reads, as a govuk_attachment
    # source does, and of where its table is in it, which the build reads and
    # the fetch does not, but which no source of this pattern may leave out
    sheet: str = Field(alias=SHEET, min_length=1, strict=True)
    header: str = Field(alias=HEADER, min_length=1, strict=True)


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
    sought = _sought(source=source)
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
    sought = _sought(source=source)
    with tempfile.TemporaryDirectory() as folder:
        url = _current(
            client=client,
            source=source,
            located=located,
            sought=sought,
            into=Path(folder),
        )
    return client.probe(url=url, source=source)


def _sought(*, source: Source) -> Sought:
    # Before a byte is fetched, so a source that does not say which file it
    # reads, or where its table is, asks nothing of the page
    try:
        return Sought.model_validate(source.params)
    except ValidationError as error:
        msg = (
            f"ons_dataset needs params.{MEDIA_TYPE}, params.{FILENAME_PREFIX},"
            f" params.{FILENAME_SUFFIX}, params.{SHEET} and params.{HEADER}, each"
            " text, and no others: the type its file is served as, how the file's"
            " name starts and ends, and the sheet and first header cell of its"
            f" table: {error}"
        )
        raise FetchError(msg) from error


def _current(
    *, client: HttpClient, source: Source, located: Located, sought: Sought, into: Path
) -> str:
    page = located.url
    linked = _linked(
        html=_page(client=client, source=source, url=page, into=into), page=page
    )
    if not linked:
        msg = (
            f"{page} links to no file of its dataset, at"
            f" {FILE_PATH}?{URI}=<its path>/<edition>/<file>"
        )
        raise FetchError(msg)
    # The ONS lists a dataset's editions newest first, each with its file
    newest = linked[0].edition
    edition = [each for each in linked if each.edition == newest]
    fitting = [each for each in edition if sought.fits(filename=each.filename)]
    match fitting:
        case [one]:
            return one.url
        case []:
            # Each file named, so a release that names its file anew can be
            # declared without asking the page by hand
            msg = (
                f"{page} has no file named {sought.prefix}...{sought.suffix} in its"
                f" newest edition, {newest}; the files it holds: {_names(of=edition)}"
            )
        case _:
            msg = (
                f"{page} has {len(fitting)} files named"
                f" {sought.prefix}...{sought.suffix} in its newest edition,"
                f" {newest}, so which one a key reads is not known:"
                f" {_names(of=fitting)}"
            )
    raise FetchError(msg)


def _names(*, of: list[Linked]) -> str:
    return ", ".join(each.filename for each in of)


def _page(*, client: HttpClient, source: Source, url: str, into: Path) -> str:
    # Read and let go: only the file is kept
    download = client.download(
        url=url, source=source, media_types=PAGE_TYPES, into=into
    )
    try:
        body = download.path.read_bytes()
    finally:
        download.path.unlink()
    try:
        return body.decode("utf-8")
    except UnicodeDecodeError as error:
        msg = f"{url} answered with a page that is not UTF-8: {error}"
        raise FetchError(msg) from error


def _linked(*, html: str, page: str) -> list[Linked]:
    # Each file of the dataset the page links to, once, in page order. A link
    # to another dataset's file, or to an earlier version of an edition's,
    # under its previous/v<N>, is passed over, as is one that is no url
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
        edition, _, filename = uris[0].removeprefix(dataset).partition("/")
        if uris[0].startswith(dataset) and edition and filename and "/" not in filename:
            found.setdefault(url, Linked(edition=edition, filename=filename, url=url))
    return list(found.values())

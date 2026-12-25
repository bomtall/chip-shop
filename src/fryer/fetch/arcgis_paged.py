import json
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO
from urllib.parse import urlencode

from pydantic import Field, ValidationError

from fryer.core.frozen import FrozenModel
from fryer.fetch.errors import FetchError
from fryer.fetch.probed import Probed
from fryer.store.fetch_record import Download

if TYPE_CHECKING:
    from datetime import datetime

    from fryer.core.declaration import Source
    from fryer.fetch.client import HttpClient
    from fryer.fetch.located import Located

# ArcGIS serves GeoJSON as JSON
MEDIA_TYPES = frozenset({"application/json"})
# Longitude and latitude on WGS 84, GeoJSON's own, so a shape needs no
# coordinate system stored beside it. Asked for by name, not left to the
# server's default; ArcGIS converts from the grid a layer is kept in
WGS84 = 4326
# Each page is kept as the source served it, one to a line, so what is stored
# is the bytes the source sent, and a build reads one page at a time
LINE = b"\n"


class Paging(FrozenModel):
    # The params this pattern reads from a source.
    # Features asked for in each page: at most the layer's maxRecordCount, and
    # fewer where its shapes are large, so a page stays small
    page_size: int = Field(ge=1, strict=True)
    # The layer's object id field, so the pages are cut from one fixed order
    order_by: str = Field(min_length=1, strict=True)


@dataclass(frozen=True, kw_only=True)
class _Answer:
    # One request's download, its bytes, and those bytes read as JSON
    download: Download
    body: bytes
    parsed: dict[str, object]


@dataclass(frozen=True, kw_only=True)
class _Version:
    # What the server says of the layer's version, by its ETag and its
    # Last-Modified, the same for each of the layer's pages
    etag: str | None
    last_modified: datetime | None

    @classmethod
    def of(cls, *, download: Download) -> _Version:
        return cls(etag=download.etag, last_modified=download.last_modified)


def fetch(
    *, client: HttpClient, source: Source, located: Located, into: Path
) -> Download:
    # Every feature of one layer, a page at a time, into one file: the features
    # are counted first, so the pages are known to hold all of them, once
    paging = _paging(source=source)
    asked = _asked(located=located, paging=paging)
    handle, name = tempfile.mkstemp(dir=into)
    path = Path(name)
    try:
        with os.fdopen(handle, "wb") as file:
            counted = _counted(client=client, source=source, asked=asked, into=into)
            final_url = _pages(
                client=client,
                source=source,
                asked=asked,
                paging=paging,
                counted=counted,
                into=into,
                file=file,
            )
    except BaseException:
        path.unlink(missing_ok=True)
        raise
    # Known by the count, which comes first, as the pages' version must match it
    return Download(
        path=path,
        url=asked,
        final_url=final_url,
        fetched_at=counted.download.fetched_at,
        etag=counted.download.etag,
        last_modified=counted.download.last_modified,
    )


def probe(*, client: HttpClient, source: Source, located: Located) -> Probed:
    # The count a fetch starts with, and nothing more: its ETag and Last-Modified
    # are the layer's version, which the fetch record keeps. Its size is the
    # count's, not the pages', so is not compared
    asked = _asked(located=located, paging=_paging(source=source))
    with tempfile.TemporaryDirectory() as folder:
        counted = _counted(client=client, source=source, asked=asked, into=Path(folder))
    # Asked as the fetch is, whose record keeps the pages' url, not the count's
    return Probed(
        url=asked,
        final_url=counted.download.final_url,
        etag=counted.download.etag,
        last_modified=counted.download.last_modified,
        size=None,
    )


def _asked(*, located: Located, paging: Paging) -> str:
    # Every feature of the layer, in one fixed order, in WGS 84
    query = {
        "where": "1=1",
        "outFields": "*",
        "outSR": WGS84,
        "orderByFields": paging.order_by,
        "f": "geojson",
    }
    return f"{located.url}?{urlencode(query)}"


def _counted(*, client: HttpClient, source: Source, asked: str, into: Path) -> _Answer:
    return _answer(
        client=client, source=source, url=f"{asked}&returnCountOnly=true", into=into
    )


def _paging(*, source: Source) -> Paging:
    try:
        return Paging.model_validate(source.params)
    except ValidationError as error:
        msg = (
            f"arcgis_paged needs params page_size and order_by, and no others: {error}"
        )
        raise FetchError(msg) from error


def _pages(  # noqa: PLR0913 - each is a part of one fetch
    *,
    client: HttpClient,
    source: Source,
    asked: str,
    paging: Paging,
    counted: _Answer,
    into: Path,
    file: BinaryIO,
) -> str:
    # Where the pages came from, after any redirect; asked where there was none
    count = _count(answer=counted, url=asked)
    version = _Version.of(download=counted.download)
    if version.etag is None and version.last_modified is None:
        # Pages that could not be told apart from a later version's would be
        # kept as a mix of both if the layer were published again part way
        msg = (
            f"{asked} has no ETag or Last-Modified, so a change while it was paged"
            " could not be seen"
        )
        raise FetchError(msg)
    final_url = asked
    offset = 0
    while offset < count:
        paged = {"resultOffset": offset, "resultRecordCount": paging.page_size}
        url = f"{asked}&{urlencode(paged)}"
        page = _answer(client=client, source=source, url=url, into=into)
        # So a layer changed while it was paged is not kept as half of each
        if _Version.of(download=page.download) != version:
            msg = f"{asked} changed while it was paged"
            raise FetchError(msg)
        if not offset and page.download.final_url != url:
            final_url = page.download.final_url
        features = _features(answer=page, url=url)
        due = min(paging.page_size, count - offset)
        if not 0 < features <= due:
            msg = f"{url} answered with {features} features, where 1 to {due} were due"
            raise FetchError(msg)
        offset += features
        if offset == count and _more(answer=page):
            msg = f"{url} says there are more features than the {count} counted"
            raise FetchError(msg)
        if LINE in page.body:
            msg = f"{url} answered with a page over more than one line"
            raise FetchError(msg)
        # The policy's limit is of the file kept, not of each page, so a count
        # without end cannot fill the disk a page at a time
        if file.tell() + len(page.body) + len(LINE) > client.largest:
            msg = f"{asked} sent more than {client.largest} bytes over its pages"
            raise FetchError(msg)
        file.write(page.body + LINE)
    return final_url


def _answer(*, client: HttpClient, source: Source, url: str, into: Path) -> _Answer:
    download = client.download(
        url=url, source=source, media_types=MEDIA_TYPES, into=into
    )
    try:
        body = download.path.read_bytes()
    finally:
        download.path.unlink()
    try:
        parsed = json.loads(body)
    except ValueError:
        # Not JSON, or not in an encoding JSON is written in
        parsed = None
    if not isinstance(parsed, dict):
        msg = f"{url} answered with what is not a JSON object"
        raise FetchError(msg)
    # ArcGIS reports a bad query with a 200 and an error in the body
    if "error" in parsed:
        msg = f"{url} answered with an error: {parsed['error']}"
        raise FetchError(msg)
    if parsed.get("type") != "FeatureCollection":
        msg = f"{url} answered with what is not a GeoJSON FeatureCollection"
        raise FetchError(msg)
    return _Answer(download=download, body=body, parsed=parsed)


def _properties(*, answer: _Answer) -> dict[str, object]:
    properties = answer.parsed.get("properties")
    return properties if isinstance(properties, dict) else {}


def _count(*, answer: _Answer, url: str) -> int:
    count = _properties(answer=answer).get("count")
    if not isinstance(count, int) or isinstance(count, bool) or count < 0:
        msg = f"{url} did not count its features"
        raise FetchError(msg)
    if not count:
        msg = f"{url} counts no features"
        raise FetchError(msg)
    return count


def _features(*, answer: _Answer, url: str) -> int:
    features = answer.parsed.get("features")
    if not isinstance(features, list):
        msg = f"{url} answered with no list of features"
        raise FetchError(msg)
    return len(features)


def _more(*, answer: _Answer) -> bool:
    # ArcGIS's mark of a page cut short by its limit
    return _properties(answer=answer).get("exceededTransferLimit") is True

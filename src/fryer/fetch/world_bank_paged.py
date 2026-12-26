import math
import tempfile
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from pathlib import Path
from typing import TYPE_CHECKING, Annotated
from urllib.parse import urlencode

from pydantic import AfterValidator, Field, ValidationError

from fryer.core.frozen import FrozenModel
from fryer.fetch.errors import FetchError
from fryer.fetch.json_pages import json_page, page_file
from fryer.fetch.probed import Probed
from fryer.store.fetch_record import Download

if TYPE_CHECKING:
    from collections.abc import Iterator

    from fryer.core.declaration import Key, Source
    from fryer.fetch.client import HttpClient
    from fryer.fetch.json_pages import Page
    from fryer.fetch.located import Located

# Records asked for in each page, about 250 kB of them, so a page that times
# out is little to ask for again. Pages of this size of every economy are
# served from the API's cache, where narrower questions took up to two minutes
PER_PAGE = 1000
# A probe reads only what the first page says of itself, so asks for one record
PROBED = 1


def _day(value: str) -> str:
    # Read back exactly as written, so no other form of a day is taken for one
    try:
        day = date.fromisoformat(value)
    except ValueError:
        day = None
    if day is None or day.isoformat() != value:
        msg = f"{value!r} is not a day written as YYYY-MM-DD"
        raise ValueError(msg)
    return value


class Metadata(FrozenModel):
    # What the API says of a page before its records, every member of it, as
    # it names them, so a page that says more is refused, not half read
    page: int = Field(ge=1, strict=True)
    pages: int = Field(ge=0, strict=True)
    per_page: int = Field(ge=1, strict=True)
    total: int = Field(ge=0, strict=True)
    # The World Bank's source of the indicator, 2 for the World Development
    # Indicators
    sourceid: str = Field(min_length=1, strict=True)
    # The day that source was last updated, the same for every indicator in it
    lastupdated: Annotated[str, Field(strict=True), AfterValidator(_day)]

    def updated(self) -> datetime:
        # As the fetch record keeps a Last-Modified: midnight UTC of that day
        return datetime.combine(date.fromisoformat(self.lastupdated), time(), UTC)


@dataclass(frozen=True, kw_only=True)
class _Asked:
    # Every record of one indicator, for every economy and year, as JSON, so
    # many to a page
    url: str
    per_page: int

    def page(self, *, number: int) -> str:
        return f"{self.url}&{urlencode({'page': number})}"


@dataclass(frozen=True, kw_only=True)
class _Answer:
    # One page as served, what it says of itself, and its records
    page: Page
    metadata: Metadata
    records: list[object]


@dataclass(frozen=True, kw_only=True)
class _Version:
    # What every page of one fetch says alike: the source, the day it was last
    # updated, and how many of the indicator's records it holds
    sourceid: str
    lastupdated: str
    total: int

    @classmethod
    def of(cls, *, metadata: Metadata) -> _Version:
        return cls(
            sourceid=metadata.sourceid,
            lastupdated=metadata.lastupdated,
            total=metadata.total,
        )


def fetch(
    *, client: HttpClient, source: Source, located: Located, into: Path
) -> Download:
    # Every record of one indicator, a page at a time, into one file. The first
    # page says how many records there are, so the pages are known to hold all
    # of them, once
    _refuse_params(source=source)
    asked = _asked(located=located, per_page=PER_PAGE)
    with page_file(into=into, asked=asked.url, largest=client.largest) as pages:
        first = _answer(client=client, source=source, asked=asked, number=1, into=into)
        _check_pages(metadata=first.metadata, asked=asked)
        version = _Version.of(metadata=first.metadata)
        for answer in _answers(
            client=client, source=source, asked=asked, first=first, into=into
        ):
            # So a source updated while it was paged is not kept as half of each
            if _Version.of(metadata=answer.metadata) != version:
                msg = f"{asked.url} changed while it was paged"
                raise FetchError(msg)
            _check_records(answer=answer, key=located.key)
            pages.keep(body=answer.page.body, url=answer.page.download.url)
    # The API's own Last-Modified is when its cache took a copy of each url, a
    # different time for each page and each day, so it says nothing of the
    # data and is not kept. The day the source was last updated is kept in its
    # place, as the version a probe asks after
    return Download(
        path=pages.path,
        url=asked.url,
        final_url=_final(asked=asked, page=first.page),
        fetched_at=first.page.download.fetched_at,
        etag=None,
        last_modified=first.metadata.updated(),
    )


def probe(*, client: HttpClient, source: Source, located: Located) -> Probed:
    # The first page of a single record, which says the day the source was last
    # updated, as the fetch record keeps it. Its size is the page's, not the
    # pages', so is not compared
    _refuse_params(source=source)
    asked = _asked(located=located, per_page=PROBED)
    with tempfile.TemporaryDirectory() as folder:
        first = _answer(
            client=client, source=source, asked=asked, number=1, into=Path(folder)
        )
    # Asked as the fetch is, whose record keeps the pages' url, not the probe's
    return Probed(
        url=_asked(located=located, per_page=PER_PAGE).url,
        final_url=first.page.download.final_url,
        etag=None,
        last_modified=first.metadata.updated(),
        size=None,
    )


def _refuse_params(*, source: Source) -> None:
    if source.params:
        msg = "world_bank_paged reads no params, as it pages every indicator alike"
        raise FetchError(msg)


def _asked(*, located: Located, per_page: int) -> _Asked:
    query = urlencode({"format": "json", "per_page": per_page})
    return _Asked(url=f"{located.url}?{query}", per_page=per_page)


def _final(*, asked: _Asked, page: Page) -> str:
    # Where the pages came from, after any redirect; asked where there was none
    moved = page.download.final_url != page.download.url
    return page.download.final_url if moved else asked.url


def _answers(
    *, client: HttpClient, source: Source, asked: _Asked, first: _Answer, into: Path
) -> Iterator[_Answer]:
    # The first page, then each after it, asked for once the one before is kept
    yield first
    for number in range(2, first.metadata.pages + 1):
        yield _answer(
            client=client, source=source, asked=asked, number=number, into=into
        )


def _answer(
    *, client: HttpClient, source: Source, asked: _Asked, number: int, into: Path
) -> _Answer:
    url = asked.page(number=number)
    page = json_page(client=client, source=source, url=url, into=into)
    match page.parsed:
        case [dict() as said, list() as records]:
            metadata = _metadata(said=said, url=url, asked=asked, number=number)
            return _Answer(page=page, metadata=metadata, records=records)
        # The API reports a bad question with a 200 and a message alone
        case [{"message": message}]:
            msg = f"{url} answered with an error: {message}"
            raise FetchError(msg)
        case _:
            msg = (
                f"{url} answered with what is not a page of the World Bank's: what"
                " the page is, then its records"
            )
            raise FetchError(msg)


def _metadata(
    *, said: dict[str, object], url: str, asked: _Asked, number: int
) -> Metadata:
    try:
        metadata = Metadata.model_validate(said)
    except ValidationError as error:
        msg = f"{url} does not say what page it is as the World Bank does: {error}"
        raise FetchError(msg) from error
    if metadata.page != number or metadata.per_page != asked.per_page:
        msg = (
            f"{url} answered with page {metadata.page} of {metadata.per_page}"
            f" records, where page {number} of {asked.per_page} was asked for"
        )
        raise FetchError(msg)
    return metadata


def _check_pages(*, metadata: Metadata, asked: _Asked) -> None:
    if not metadata.total:
        msg = f"{asked.url} holds no records"
        raise FetchError(msg)
    pages = math.ceil(metadata.total / asked.per_page)
    if metadata.pages != pages:
        msg = (
            f"{asked.url} says its {metadata.total} records are in"
            f" {metadata.pages} pages, where {pages} were due"
        )
        raise FetchError(msg)


def _check_records(*, answer: _Answer, key: Key) -> None:
    url = answer.page.download.url
    metadata = answer.metadata
    before = (metadata.page - 1) * metadata.per_page
    due = min(metadata.per_page, metadata.total - before)
    if len(answer.records) != due:
        msg = f"{url} answered with {len(answer.records)} records, where {due} were due"
        raise FetchError(msg)
    # The key is the indicator's id, so what is kept under it is that
    # indicator's records and no other's
    others = [record for record in answer.records if _indicator(record=record) != key]
    if others:
        msg = f"{url} holds {len(others)} records not of the indicator {key}"
        raise FetchError(msg)


def _indicator(*, record: object) -> object:
    indicator = record.get("indicator") if isinstance(record, dict) else None
    return indicator.get("id") if isinstance(indicator, dict) else None

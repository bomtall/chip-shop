import math
from dataclasses import dataclass
from typing import TYPE_CHECKING
from urllib.parse import urlencode

from fryer.core.ukhsa_page import PageError, check_links, read_page
from fryer.fetch.errors import FetchError
from fryer.fetch.json_pages import json_page, page_file
from fryer.fetch.probed import Probed
from fryer.store.fetch_record import Download

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from fryer.core.declaration import Key, Source
    from fryer.core.ukhsa_page import Links
    from fryer.fetch.client import HttpClient
    from fryer.fetch.json_pages import Page
    from fryer.fetch.located import Located

# The most records the API serves a page, about 145 kB of them. Asked for more,
# it serves this many and says nothing of it, so a page's size is known only
# when it is this
PER_PAGE = 365


@dataclass(frozen=True, kw_only=True)
class _Asked:
    # Every record of one metric, for every stratum, sex, age and week, as JSON,
    # so many to a page
    url: str

    def page(self, *, number: int) -> str:
        return f"{self.url}&{urlencode({'page': number})}"


@dataclass(frozen=True, kw_only=True)
class _Answer:
    # One page as served, by its number, what it says of itself, and its records
    number: int
    served: Page
    links: Links
    records: list[object]


def fetch(
    *, client: HttpClient, source: Source, located: Located, into: Path
) -> Download:
    # Every record of one metric, a page at a time, into one file. The first
    # page says how many records there are, so the pages are known to hold all
    # of them, once
    _refuse_params(source=source)
    asked = _asked(located=located)
    with page_file(into=into, asked=asked.url, largest=client.largest) as pages:
        first = _answer(client=client, source=source, asked=asked, number=1, into=into)
        count = first.links.count
        if not count:
            # As the API answers for a metric it does not have
            msg = f"{asked.url} holds no records"
            raise FetchError(msg)
        last = _last(links=first.links)
        for answer in _answers(
            client=client, source=source, asked=asked, first=first, into=into
        ):
            # So a series updated while it was paged is not kept as half of each
            if answer.links.count != count:
                msg = f"{asked.url} changed while it was paged"
                raise FetchError(msg)
            _check_page(answer=answer, last=last, key=located.key)
            pages.keep(body=answer.served.body, url=answer.served.download.url)
    # The API sends no ETag or Last-Modified; one its cache sent would be of a
    # page, not of the series, so none is kept
    return Download(
        path=pages.path,
        url=asked.url,
        final_url=_final(asked=asked, served=first.served),
        fetched_at=first.served.download.fetched_at,
        etag=None,
        last_modified=None,
    )


def probe(*, client: HttpClient, source: Source, located: Located) -> Probed:
    # The API sends nothing that tells one version of a series from another: no
    # ETag, no Last-Modified, and no day in its records of when they were
    # revised. So nothing is asked, which would cost the source a request and
    # tell nothing, and the key is fetched again each run and kept again only
    # when its bytes differ
    del client
    _refuse_params(source=source)
    url = _asked(located=located).url
    return Probed(url=url, final_url=url, etag=None, last_modified=None, size=None)


def _refuse_params(*, source: Source) -> None:
    if source.params:
        msg = "ukhsa_paged reads no params, as it pages every metric alike"
        raise FetchError(msg)


def _asked(*, located: Located) -> _Asked:
    query = urlencode({"format": "json", "page_size": PER_PAGE})
    return _Asked(url=f"{located.url}?{query}")


def _final(*, asked: _Asked, served: Page) -> str:
    # Where the pages came from, after any redirect; asked where there was none
    moved = served.download.final_url != served.download.url
    return served.download.final_url if moved else asked.url


def _last(*, links: Links) -> int:
    # The number of the last page, as the first page's count says
    return math.ceil(links.count / PER_PAGE)


def _answers(
    *, client: HttpClient, source: Source, asked: _Asked, first: _Answer, into: Path
) -> Iterator[_Answer]:
    # The first page, then each after it, asked for once the one before is kept
    yield first
    for number in range(first.number + 1, _last(links=first.links) + 1):
        yield _answer(
            client=client, source=source, asked=asked, number=number, into=into
        )


def _answer(
    *, client: HttpClient, source: Source, asked: _Asked, number: int, into: Path
) -> _Answer:
    url = asked.page(number=number)
    served = json_page(client=client, source=source, url=url, into=into)
    try:
        said = read_page(parsed=served.parsed)
    except PageError as error:
        raise _answered(url=url, error=error) from error
    return _Answer(number=number, served=served, links=said.links, records=said.records)


def _check_page(*, answer: _Answer, last: int, key: Key) -> None:
    url = answer.served.download.url
    try:
        check_links(links=answer.links, number=answer.number, pages=last)
    except PageError as error:
        raise _answered(url=url, error=error) from error
    before = (answer.number - 1) * PER_PAGE
    due = min(PER_PAGE, answer.links.count - before)
    if len(answer.records) != due:
        msg = f"{url} answered with {len(answer.records)} records, where {due} were due"
        raise FetchError(msg)
    # The key is the metric's name, so what is kept under it is that metric's
    # records and no other's
    others = [record for record in answer.records if _metric(record=record) != key]
    if others:
        msg = f"{url} holds {len(others)} records not of the metric {key}"
        raise FetchError(msg)


def _answered(*, url: str, error: PageError) -> FetchError:
    # A page not as the API writes one, or not the one asked for
    return FetchError(f"what {url} answered {error}")


def _metric(*, record: object) -> object:
    return record.get("metric") if isinstance(record, dict) else None

import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import Field, ValidationError

from fryer.core.frozen import FrozenModel
from fryer.fetch.errors import FetchError
from fryer.fetch.json_pages import json_page, page_file
from fryer.fetch.probed import Probed
from fryer.store.fetch_record import Download

if TYPE_CHECKING:
    from fryer.core.declaration import Key, Source
    from fryer.fetch.client import HttpClient
    from fryer.fetch.json_pages import Page
    from fryer.fetch.located import Located

# The API answers with every record of an indicator at once, 42 MB for the
# largest, and links to no next page, even when asked for pages of a few. It
# is asked to count them too, so an answer cut short at the end of a record,
# or by a limit the server applies without saying so, is refused
WHOLE = "$count=true"
# A probe reads only the newest time a record is dated, so asks for that alone
NEWEST = "$select=Date&$orderby=Date%20desc&$top=1"
# The fields of a record the fetch reads, as the API names them
INDICATOR = "IndicatorCode"
DATE = "Date"


class Answer(FrozenModel):
    # What the API answers for an indicator, every member of it as the API
    # names them, so an answer that says more, such as a link to the rest of
    # its records, is refused, not half read
    context: str = Field(alias="@odata.context", min_length=1, strict=True)
    count: int = Field(alias="@odata.count", ge=0, strict=True)
    value: list[object]


class Dated(FrozenModel):
    # A record of which only the time WHO dates it was asked for
    date: str = Field(alias=DATE, strict=True)


class Newest(FrozenModel):
    # What the API answers for the newest record's date: that one record
    context: str = Field(alias="@odata.context", min_length=1, strict=True)
    value: tuple[Dated]


def fetch(
    *, client: HttpClient, source: Source, located: Located, into: Path
) -> Download:
    # Every record of one indicator, in one answer kept as served, on its line
    _refuse_params(source=source)
    url = f"{located.url}?{WHOLE}"
    with page_file(into=into, asked=url, largest=client.largest) as pages:
        page = json_page(client=client, source=source, url=url, into=into)
        updated = _check_records(
            answer=_answer(page=page, url=url), url=url, key=located.key
        )
        pages.keep(body=page.body, url=url)
    # The API sends no ETag or Last-Modified. The newest time WHO dates a
    # record is kept in their place, as the version a probe asks after
    return Download(
        path=pages.path,
        url=url,
        final_url=page.download.final_url,
        fetched_at=page.download.fetched_at,
        etag=None,
        last_modified=updated,
    )


def probe(*, client: HttpClient, source: Source, located: Located) -> Probed:
    # The newest record's date, which the fetch record keeps. Its size is the
    # one record's, not the answer's, so is not compared
    _refuse_params(source=source)
    url = f"{located.url}?{NEWEST}"
    with tempfile.TemporaryDirectory() as folder:
        page = json_page(client=client, source=source, url=url, into=Path(folder))
    try:
        newest = Newest.model_validate(page.parsed)
    except ValidationError as error:
        msg = (
            f"{url} did not answer as the GHO's OData API does, with the newest"
            f" record's date alone: {error}"
        )
        raise FetchError(msg) from error
    # Asked as the fetch is, whose record keeps the answer's url, not the probe's
    return Probed(
        url=f"{located.url}?{WHOLE}",
        etag=None,
        last_modified=_dated(text=newest.value[0].date, url=url),
        size=None,
    )


def _refuse_params(*, source: Source) -> None:
    if source.params:
        msg = "gho_odata reads no params, as it asks for every indicator alike"
        raise FetchError(msg)


def _answer(*, page: Page, url: str) -> Answer:
    try:
        answer = Answer.model_validate(page.parsed)
    except ValidationError as error:
        msg = (
            f"{url} did not answer as the GHO's OData API does, counting its"
            f" records and listing them alone: {error}"
        )
        raise FetchError(msg) from error
    if len(answer.value) != answer.count:
        msg = (
            f"{url} answered with {len(answer.value)} records, where it counts"
            f" {answer.count}"
        )
        raise FetchError(msg)
    if not answer.count:
        msg = f"{url} holds no records"
        raise FetchError(msg)
    return answer


def _check_records(*, answer: Answer, url: str, key: Key) -> datetime:
    # The key is the indicator's code, so what is kept under it is that
    # indicator's records and no other's. Gives the newest time one is dated
    others = [
        record
        for record in answer.value
        if _field(record=record, name=INDICATOR) != key
    ]
    if others:
        msg = f"{url} holds {len(others)} records not of the indicator {key}"
        raise FetchError(msg)
    return max(
        _dated(text=_field(record=record, name=DATE), url=url)
        for record in answer.value
    )


def _field(*, record: object, name: str) -> object:
    return record.get(name) if isinstance(record, dict) else None


def _dated(*, text: object, url: str) -> datetime:
    # As WHO writes it, in Central European time with its offset; in UTC, as
    # every time fryer keeps is
    when = _time(text=text)
    if when is None or when.tzinfo is None:
        msg = f"{url} holds a record dated {text!r}, not a time with its offset"
        raise FetchError(msg)
    # One with an offset at the ends of the calendar has no time in UTC
    try:
        return when.astimezone(UTC)
    except OverflowError as error:
        msg = f"{url} holds a record dated {text!r}, out of the range of a time"
        raise FetchError(msg) from error


def _time(*, text: object) -> datetime | None:
    if not isinstance(text, str):
        return None
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return None

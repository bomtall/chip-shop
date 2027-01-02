import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from fryer.fetch.errors import FetchError
from fryer.fetch.json_pages import json_page
from fryer.fetch.named_file import Held, WantedOffered, chosen, newest, wanted_of
from fryer.fetch.probed import Probed

if TYPE_CHECKING:
    from fryer.core.declaration import Source
    from fryer.fetch.client import HttpClient
    from fryer.fetch.located import Located
    from fryer.store.fetch_record import Download


@dataclass(frozen=True, kw_only=True)
class Attachment:
    # One file a page attaches, as the Content API describes it. Each file
    # uploaded is served at a url of its own, so a new release is a new url
    filename: str
    url: str
    # The bytes the file is, None where the API does not say
    size: int | None


def fetch(
    *, client: HttpClient, source: Source, located: Located, into: Path
) -> Download:
    return fetch_attached(
        client=client,
        source=source,
        located=located,
        wanted=wanted_of(source=source, model=WantedOffered),
        into=into,
    )


def probe(*, client: HttpClient, source: Source, located: Located) -> Probed:
    return probe_attached(
        client=client,
        source=source,
        located=located,
        wanted=wanted_of(source=source, model=WantedOffered),
    )


def fetch_attached(
    *,
    client: HttpClient,
    source: Source,
    located: Located,
    wanted: WantedOffered,
    into: Path,
) -> Download:
    # The file the page attaches now, found through the page, then fetched as
    # one file, so what is kept is the file and not the page. Given what the
    # source wants checked already, as each pattern that finds a file so
    # checks its own params
    attachment = _attachment(
        client=client, source=source, located=located, wanted=wanted, into=into
    )
    return client.download(
        url=attachment.url,
        source=source,
        media_types=frozenset({wanted.media_type}),
        into=into,
    )


def probe_attached(
    *, client: HttpClient, source: Source, located: Located, wanted: WantedOffered
) -> Probed:
    # The page alone, which names the file it attaches now and its size. The
    # file is not asked after: its url is new for each upload, and its ETag is
    # when it was uploaded and its size, so a HEAD would say nothing more
    with tempfile.TemporaryDirectory() as folder:
        attachment = _attachment(
            client=client,
            source=source,
            located=located,
            wanted=wanted,
            into=Path(folder),
        )
    return Probed(
        url=attachment.url,
        etag=None,
        last_modified=None,
        size=attachment.size,
    )


def _attachment(
    *,
    client: HttpClient,
    source: Source,
    located: Located,
    wanted: WantedOffered,
    into: Path,
) -> Attachment:
    # The newest edition where the page attaches each beside those before it,
    # judged by where the key was last fetched from and the run's clock
    page = json_page(client=client, source=source, url=located.url, into=into)
    held = Held(fetched=located.fetched, today=client.clock.now().date())
    return chosen(
        offered=newest(
            offered=_attachments(parsed=page.parsed, url=located.url),
            wanted=wanted,
            holder=located.url,
            verb="attaches",
            held=held,
        ),
        wanted=wanted,
        holder=located.url,
        verb="attaches",
    )


def _attachments(*, parsed: object, url: str) -> list[Attachment]:
    match parsed:
        case {"details": {"attachments": list() as listed}}:
            return [
                attachment
                for each in listed
                if (attachment := _attached(each=each)) is not None
            ]
        case _:
            msg = (
                f"{url} answered with what is not a GOV.UK page of attachments:"
                " a content item with a list of them in its details"
            )
            raise FetchError(msg)


def _attached(*, each: object) -> Attachment | None:
    # An attachment that is no file, such as an HTML publication or a link to
    # another site, has no filename, so no key can read it
    match each:
        case {"filename": str() as filename, "url": str() as url, **others}:
            size = others.get("file_size")
            return Attachment(
                filename=filename,
                url=url,
                size=size if isinstance(size, int) else None,
            )
        case _:
            return None

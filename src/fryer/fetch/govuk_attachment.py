import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import Field, ValidationError

from fryer.core.frozen import FrozenModel
from fryer.fetch.errors import FetchError
from fryer.fetch.http_file import MEDIA_TYPE
from fryer.fetch.json_pages import json_page
from fryer.fetch.probed import Probed

if TYPE_CHECKING:
    from fryer.core.declaration import Source
    from fryer.fetch.client import HttpClient
    from fryer.fetch.located import Located
    from fryer.store.fetch_record import Download

# The parameters this pattern reads beside http_file's media_type: how the
# filename of the attachment a key reads starts and ends, as a release writes
# its period between them, as in elec_region_stacked_2005-2025.csv
FILENAME_PREFIX = "filename_prefix"
FILENAME_SUFFIX = "filename_suffix"


class Wanted(FrozenModel):
    # What a source says of the attachment its key reads, its params and no
    # others, so a param the pattern does not read is not taken as read: the
    # type the file is served as, so an error page is refused, and how its
    # filename starts and ends, which stay as each release names the file anew
    media_type: str = Field(alias=MEDIA_TYPE, min_length=1, strict=True)
    prefix: str = Field(alias=FILENAME_PREFIX, min_length=1, strict=True)
    suffix: str = Field(alias=FILENAME_SUFFIX, min_length=1, strict=True)

    def fits(self, *, filename: str) -> bool:
        # Long enough for both, so neither is read from the other's letters
        return (
            len(filename) >= len(self.prefix) + len(self.suffix)
            and filename.startswith(self.prefix)
            and filename.endswith(self.suffix)
        )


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
    # The file the page attaches now, found through the page, then fetched as
    # one file, so what is kept is the file and not the page
    wanted = _wanted(source=source)
    attachment = _attachment(
        client=client, source=source, located=located, wanted=wanted, into=into
    )
    return client.download(
        url=attachment.url,
        source=source,
        media_types=frozenset({wanted.media_type}),
        into=into,
    )


def probe(*, client: HttpClient, source: Source, located: Located) -> Probed:
    # The page alone, which names the file it attaches now and its size. The
    # file is not asked after: its url is new for each upload, and its ETag is
    # when it was uploaded and its size, so a HEAD would say nothing more
    wanted = _wanted(source=source)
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
        final_url=attachment.url,
        etag=None,
        last_modified=None,
        size=attachment.size,
    )


def _wanted(*, source: Source) -> Wanted:
    # Before a byte is fetched, so a source that does not say which file it
    # reads asks nothing of the page
    try:
        return Wanted.model_validate(source.params)
    except ValidationError as error:
        msg = (
            f"govuk_attachment needs params.{MEDIA_TYPE}, params.{FILENAME_PREFIX}"
            f" and params.{FILENAME_SUFFIX}, each text, and no others: the type its"
            f" file is served as, and how the file's name starts and ends: {error}"
        )
        raise FetchError(msg) from error


def _attachment(
    *, client: HttpClient, source: Source, located: Located, wanted: Wanted, into: Path
) -> Attachment:
    page = json_page(client=client, source=source, url=located.url, into=into)
    attached = _attachments(parsed=page.parsed, url=located.url)
    fitting = [each for each in attached if wanted.fits(filename=each.filename)]
    match fitting:
        case [one]:
            return one
        case []:
            # Each file named, so a release that names its file anew can be
            # declared without asking the page by hand
            msg = (
                f"{located.url} attaches no file named"
                f" {wanted.prefix}...{wanted.suffix}; the files it attaches:"
                f" {_names(attachments=attached)}"
            )
        case _:
            msg = (
                f"{located.url} attaches {len(fitting)} files named"
                f" {wanted.prefix}...{wanted.suffix}, so which one a key reads is"
                f" not known: {_names(attachments=fitting)}"
            )
    raise FetchError(msg)


def _names(*, attachments: list[Attachment]) -> str:
    return ", ".join(each.filename for each in attachments) or "none"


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

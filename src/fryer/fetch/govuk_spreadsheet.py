import tempfile
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import Field, ValidationError

from fryer.core.sheet_layout import HEADER, SHEET
from fryer.fetch.errors import FetchError
from fryer.fetch.govuk_attachment import (
    FILENAME_PREFIX,
    FILENAME_SUFFIX,
    Wanted,
    _attachment,
)
from fryer.fetch.http_file import MEDIA_TYPE
from fryer.fetch.probed import Probed

if TYPE_CHECKING:
    from fryer.core.declaration import Source
    from fryer.fetch.client import HttpClient
    from fryer.fetch.located import Located
    from fryer.store.fetch_record import Download

# A workbook a GOV.UK page attaches, found through the page by
# fryer.fetch.govuk_attachment's own finder, imported rather than shared by a
# change to that module, which would give its fetch a new code hash, and so
# fetch every key it has kept again


class WantedSheet(Wanted):
    # What govuk_attachment's sources say of the file, and where in the
    # workbook the build finds the table, which the declaration's layout is
    # checked for as it loads; these five params and no others
    sheet: str = Field(alias=SHEET, min_length=1, strict=True)
    header: str = Field(alias=HEADER, min_length=1, strict=True)


def fetch(
    *, client: HttpClient, source: Source, located: Located, into: Path
) -> Download:
    # The workbook the page attaches now, kept as served, as for
    # govuk_attachment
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
    # The page alone, as for govuk_attachment: the workbook's url is new for
    # each upload, and the page gives its size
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
        etag=None,
        last_modified=None,
        size=attachment.size,
    )


def _wanted(*, source: Source) -> WantedSheet:
    # Before a byte is fetched, so a source that does not say which workbook
    # it reads, or where in it, asks nothing of the page
    try:
        return WantedSheet.model_validate(source.params)
    except ValidationError as error:
        msg = (
            f"govuk_spreadsheet needs params.{MEDIA_TYPE}, params.{FILENAME_PREFIX},"
            f" params.{FILENAME_SUFFIX}, params.{SHEET} and params.{HEADER}, each"
            " text, and no others: the type its workbook is served as, how the"
            " file's name starts and ends, and the sheet its table is on and the"
            f" first cell of the table's header: {error}"
        )
        raise FetchError(msg) from error

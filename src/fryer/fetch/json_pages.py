import json
import os
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO

from fryer.fetch.errors import FetchError

if TYPE_CHECKING:
    from collections.abc import Generator

    from fryer.core.declaration import Source
    from fryer.fetch.client import HttpClient
    from fryer.store.fetch_record import Download

# What a paged API that answers in JSON serves each page as
MEDIA_TYPES = frozenset({"application/json"})
# Each page is kept as the source served it, one to a line, so what is stored
# is the bytes the source sent, and a build reads one page at a time
LINE = b"\n"


@dataclass(frozen=True, kw_only=True)
class Page:
    # One request's download, its bytes, and those bytes read as JSON: None
    # where they are not JSON, for each pattern to refuse as it says
    download: Download
    body: bytes
    parsed: object


def json_page(*, client: HttpClient, source: Source, url: str, into: Path) -> Page:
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
    return Page(download=download, body=body, parsed=parsed)


class PageFile:
    # The pages of one fetch, kept one to a line in one file

    def __init__(self, *, path: Path, file: BinaryIO, asked: str, largest: int) -> None:
        self.path = path
        self._file = file
        self._asked = asked
        self._largest = largest

    def keep(self, *, body: bytes, url: str) -> None:
        if LINE in body:
            msg = f"{url} answered with a page over more than one line"
            raise FetchError(msg)
        # The policy's limit is of the file kept, not of each page, so a count
        # without end cannot fill the disk a page at a time
        if self._file.tell() + len(body) + len(LINE) > self._largest:
            msg = f"{self._asked} sent more than {self._largest} bytes over its pages"
            raise FetchError(msg)
        self._file.write(body + LINE)


@contextmanager
def page_file(*, into: Path, asked: str, largest: int) -> Generator[PageFile]:
    # A new file in into, removed unless every page of it arrived
    handle, name = tempfile.mkstemp(dir=into)
    path = Path(name)
    try:
        with os.fdopen(handle, "wb") as file:
            yield PageFile(path=path, file=file, asked=asked, largest=largest)
    except BaseException:
        path.unlink(missing_ok=True)
        raise

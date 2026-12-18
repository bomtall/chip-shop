import contextlib
import hashlib
import os
import shutil
import tempfile
from pathlib import Path
from typing import BinaryIO

from fryer.core.ids import HEX, ContentHash
from fryer.store.interface import StoreError

# Read and hashed a piece at a time, so a file larger than memory is stored
CHUNK = 1024 * 1024
# Readable by the owner and the access class's group, and by no one written to
READ_ONLY = 0o440
# The length of a SHA-256 written in hex
DIGEST_LENGTH = 64


class RawStore:
    # The raw half of a store on disk, for one access class: the source bytes in
    # raw/<sha256>, and tmp/ for writes in progress, on the same file system so
    # a finished write can be linked into place in one step

    def __init__(self, *, root: Path) -> None:
        self._raw = root / "raw"
        self._tmp = root / "tmp"

    def put(self, *, source: Path) -> ContentHash:
        self._raw.mkdir(parents=True, exist_ok=True)
        self._tmp.mkdir(parents=True, exist_ok=True)
        with source.open("rb") as reading:
            handle, name = tempfile.mkstemp(dir=self._tmp)
            temporary = Path(name)
            try:
                content = _copied(reading=reading, handle=handle)
                temporary.chmod(READ_ONLY)
                _link(temporary=temporary, target=self._raw / content)
                _sync(directory=self._raw)
            finally:
                # Linked or not, the temporary name goes: on an error the bytes
                # are left nowhere, and once linked they live on under raw/
                temporary.unlink(missing_ok=True)
        return content

    def open(self, *, content: ContentHash) -> BinaryIO:
        # Checked first, so a name such as ../x cannot read outside raw/
        if len(content) != DIGEST_LENGTH or not set(content) <= HEX:
            msg = f"{content!r} is not a SHA-256 in lower-case hex"
            raise StoreError(msg)
        try:
            return (self._raw / content).open("rb")
        except FileNotFoundError as error:
            msg = f"no raw object {content}"
            raise StoreError(msg) from error

    def sweep(self) -> None:
        # What a write killed part way left behind. Only the run that holds the
        # single-writer lock may call this: any other write may be in progress
        if self._tmp.is_dir():
            shutil.rmtree(self._tmp)


def _copied(*, reading: BinaryIO, handle: int) -> ContentHash:
    # Hashed as it is written, so the name is the hash of the bytes on disk,
    # read once, even if the source changes while it is copied
    digest = hashlib.sha256()
    with os.fdopen(handle, "wb") as writing:
        while chunk := reading.read(CHUNK):
            digest.update(chunk)
            writing.write(chunk)
        writing.flush()
        # On disk before it has a name, so a power cut cannot name lost bytes
        os.fsync(writing.fileno())
    return ContentHash(digest.hexdigest())


def _link(*, temporary: Path, target: Path) -> None:
    # A link never replaces a file: the same bytes stored again are one object,
    # and an object, once there, is never written to again
    with contextlib.suppress(FileExistsError):
        target.hardlink_to(temporary)


def _sync(*, directory: Path) -> None:
    # The new name is on disk too, not only the bytes it names
    handle = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(handle)
    finally:
        os.close(handle)

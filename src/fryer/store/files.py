import os
from typing import TYPE_CHECKING

from fryer.core.ids import HEX, ContentHash
from fryer.store.interface import StoreError

if TYPE_CHECKING:
    from pathlib import Path

# Readable by the owner and the access class's group, and by no one written to
READ_ONLY = 0o440
# A folder that can be listed and entered, but not added to or emptied
READ_ONLY_FOLDER = 0o550
# The length of a SHA-256 written in hex
DIGEST_LENGTH = 64


def checked(*, content: ContentHash) -> ContentHash:
    # Checked before it names a path, so a name such as ../x cannot read outside
    if len(content) != DIGEST_LENGTH or not set(content) <= HEX:
        msg = f"{content!r} is not a SHA-256 in lower-case hex"
        raise StoreError(msg)
    return content


def sync(*, directory: Path) -> None:
    # A new name is on disk too, not only the bytes it names
    handle = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(handle)
    finally:
        os.close(handle)

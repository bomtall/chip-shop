import os
import string
from typing import TYPE_CHECKING

from fryer.core.ids import HEX, ContentHash
from fryer.store.interface import StoreError

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.ids import RunId

# Readable by the owner and the access class's group, and by no one written to
READ_ONLY = 0o440
# A folder that can be listed and entered, but not added to or emptied
READ_ONLY_FOLDER = 0o550
# One that can be moved too, as a folder can be only while it can be written to
WRITABLE_FOLDER = 0o750
# The length of a SHA-256 written in hex
DIGEST_LENGTH = 64
# A run id names a file or a folder, so it may hold nothing that reads as a
# path, such as a slash or a leading dot; ids look like 20261011T020000Z-4f2a
RUN_ID = frozenset(string.ascii_letters + string.digits + "-")


def is_digest(*, name: str) -> bool:
    return len(name) == DIGEST_LENGTH and set(name) <= HEX


def checked(*, content: ContentHash) -> ContentHash:
    # Checked before it names a path, so a name such as ../x cannot read outside
    if not is_digest(name=content):
        msg = f"{content!r} is not a SHA-256 in lower-case hex"
        raise StoreError(msg)
    return content


def linked(*, path: Path) -> bool:
    # Not exists or is_symlink, which take any error, such as no permission,
    # for nothing there
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True


def is_run_name(*, name: str) -> bool:
    return bool(name) and set(name) <= RUN_ID


def run_name(*, run: RunId) -> str:
    if not is_run_name(name=run):
        msg = f"{run!r} cannot name a file: a run id is letters, digits and -"
        raise StoreError(msg)
    return run


def sync(*, directory: Path) -> None:
    # A new name is on disk too, not only the bytes it names
    handle = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(handle)
    finally:
        os.close(handle)


def point(*, current: Path, target: Path, tmp: Path) -> None:
    # Made in tmp and renamed over current: a rename replaces a name in one
    # step, so there is no moment with no current, or half of one. The target
    # is relative to current's folder, so the tree still reads once restored
    # somewhere else
    link = tmp / f"{target.name}.{current.name}"
    link.unlink(missing_ok=True)
    try:
        link.symlink_to(target)
        link.replace(current)
        sync(directory=current.parent)
    finally:
        # Gone once renamed; left only if the rename failed
        link.unlink(missing_ok=True)


def is_current(*, current: Path, target: Path) -> bool:
    try:
        return current.readlink() == target
    except FileNotFoundError:
        return False

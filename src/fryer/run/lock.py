import fcntl
import os
from contextlib import contextmanager
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

# At the root of the write location, beside the trees it guards
LOCK = ".fryer-lock"
# Only the writer opens it; readers are never blocked by the lock
PRIVATE = 0o600


class LockError(Exception):
    pass


@contextmanager
def write_lock(*, location: Path) -> Generator[None]:
    # One writer at a time in a location: a run, and later a deploy. Held by
    # the kernel for as long as the file is open, so a run that is killed
    # gives it up with nothing left to clear
    location.mkdir(parents=True, exist_ok=True)
    handle = os.open(location / LOCK, os.O_RDWR | os.O_CREAT, PRIVATE)
    try:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            # Refused, not waited for: the next scheduled run picks up the work
            msg = f"another run is writing to {location}; only one may at a time"
            raise LockError(msg) from error
        yield
    finally:
        os.close(handle)

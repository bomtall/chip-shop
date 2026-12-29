import shutil
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from pathlib import Path


class FreeSpace(Protocol):
    # The one way a run reads how much disk is free, so a test can say instead

    def __call__(self, *, path: Path) -> int: ...


class HeadroomError(Exception):
    pass


def disk_free(*, path: Path) -> int:
    # What an unprivileged writer may use, not counting space kept for root
    return shutil.disk_usage(path).free


def require_headroom(*, location: Path, minimum: int, free_space: FreeSpace) -> None:
    # Before a run writes anything: append-only raw and snapshots only grow,
    # and a disk filled part way through a write fails far from its cause
    free = free_space(path=location)
    if free < minimum:
        msg = (
            f"only {free:,} bytes are free at {location}, fewer than the"
            f" {minimum:,} FRYER_MIN_FREE_BYTES asks a run to start with;"
            " nothing was run"
        )
        raise HeadroomError(msg)

import secrets
from typing import TYPE_CHECKING

from fryer.core.ids import RunId

if TYPE_CHECKING:
    from datetime import datetime

# Two runs started in the same second are told apart by this many random bytes
SUFFIX_BYTES = 2


def new_run_id(*, started_at: datetime) -> RunId:
    # Such as 20261011T020000Z-4f2a: sorts by when it started, and says so.
    # Random, which only the runner may be; never a build
    return RunId(f"{started_at:%Y%m%dT%H%M%SZ}-{secrets.token_hex(SUFFIX_BYTES)}")

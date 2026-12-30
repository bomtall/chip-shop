from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path

# What tests declare as FRYER_MIN_FREE_BYTES, far below what PLENTY says
HEADROOM = 1_000_000


@dataclass(frozen=True, kw_only=True)
class FreeBytes:
    # As much free wherever asked, so no test reads a real disk
    free: int

    def __call__(self, *, path: Path) -> int:
        del path
        return self.free


PLENTY = FreeBytes(free=10**15)

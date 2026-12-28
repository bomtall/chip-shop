from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path


class RenameError(OSError):
    pass


class DiskFullError(OSError):
    pass


def names(*, directory: Path) -> list[str]:
    return sorted(path.name for path in directory.iterdir())


def fail_to_rename(self: Path, target: Path) -> Path:
    # Patched over Path.replace, so a swap fails where it would publish
    msg = f"cannot rename {self} to {target}"
    raise RenameError(msg)

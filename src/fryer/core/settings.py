import os
import pwd
from enum import StrEnum, auto
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import NonNegativeInt

from fryer.core.frozen import FrozenModel

# The headroom a run needs where FRYER_MIN_FREE_BYTES is unset, so a space the
# owners never configured is still guarded, not left to fill its disk
DEFAULT_MIN_FREE_BYTES = 50_000_000_000

if TYPE_CHECKING:
    from collections.abc import Mapping


class Env(StrEnum):
    PROD = auto()
    TEST = auto()
    DEV = auto()


# The root of each space holds this file, naming the space; machine setup writes it
SPACE_MARKER = ".fryer-space"
# Only the matching service account, with the matching FRYER_ENV, may write here
GUARDED_SPACES = frozenset({Env.PROD, Env.TEST})


class Settings(FrozenModel):
    env: Env
    path_write: Path | None
    path_read: tuple[Path, ...]
    # The free bytes a run needs in its write location to start
    min_free_bytes: NonNegativeInt

    @property
    def lookup(self) -> tuple[Path, ...]:
        # The write location shadows every read location; each place is searched once
        first = () if self.path_write is None else (self.path_write,)
        return tuple(dict.fromkeys((*first, *self.path_read)))


class SettingsError(Exception):
    pass


def current_user() -> str:
    # From the process's user id, not $USER, which anyone can set
    return pwd.getpwuid(os.geteuid()).pw_name


def load_settings(*, environ: Mapping[str, str], user: str) -> Settings:
    name = environ.get("FRYER_ENV")
    if name not in Env:
        msg = f"FRYER_ENV must be one of {', '.join(Env)}, not {name!r}"
        raise SettingsError(msg)
    env = Env(name)
    # Set but empty means no write location, as unset does
    write = environ.get("FRYER_PATH_WRITE", "")
    path_write = _absolute(name="FRYER_PATH_WRITE", value=write) if write else None
    path_read = tuple(
        _absolute(name="FRYER_PATH_READ", value=value)
        for value in environ.get("FRYER_PATH_READ", "").split(os.pathsep)
        if value
    )
    if path_write is not None:
        _guard_write(path=path_write, env=env, user=user)
    return Settings(
        env=env,
        path_write=path_write,
        path_read=path_read,
        min_free_bytes=_bytes(
            name="FRYER_MIN_FREE_BYTES", value=environ.get("FRYER_MIN_FREE_BYTES", "")
        ),
    )


def space_of(*, path: Path) -> str | None:
    for place in (path, *path.parents):
        try:
            return (place / SPACE_MARKER).read_text(encoding="utf-8").strip()
        except FileNotFoundError, NotADirectoryError:
            continue
        except OSError as error:
            # A marker that cannot be read could be prod's, so it is not skipped
            msg = f"cannot tell which space {path} is in: {error}"
            raise SettingsError(msg) from error
    return None


def _absolute(*, name: str, value: str) -> Path:
    path = Path(value)
    if not path.is_absolute():
        msg = (
            f"{name} must hold absolute paths, so that it does not depend on"
            f" where fryer runs: {value!r}"
        )
        raise SettingsError(msg)
    return path


def _bytes(*, name: str, value: str) -> int:
    # Set but empty means unset, as for the paths; digits alone, so a unit or
    # a sign is refused, not misread
    if not value:
        return DEFAULT_MIN_FREE_BYTES
    if not (value.isascii() and value.isdigit()):
        msg = f"{name} must be a whole number of bytes, such as 50000000000: {value!r}"
        raise SettingsError(msg)
    return int(value)


def _guard_write(*, path: Path, env: Env, user: str) -> None:
    space = space_of(path=path)
    if space in GUARDED_SPACES and (env != space or user != f"fryer-{space}"):
        msg = (
            f"refusing to write to the {space} space at {path}: only fryer-{space}"
            f" with FRYER_ENV={space} may, not {user} with FRYER_ENV={env}"
        )
        raise SettingsError(msg)

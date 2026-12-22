import stat
from typing import TYPE_CHECKING

import pytest

from fryer.run.lock import LOCK, PRIVATE, LockError, write_lock

if TYPE_CHECKING:
    from pathlib import Path


class _HolderError(Exception):
    pass


def test_a_second_writer_is_refused_while_the_first_holds_the_lock(
    tmp_path: Path,
) -> None:
    with (
        write_lock(location=tmp_path),
        pytest.raises(LockError) as raised,
        write_lock(location=tmp_path),
    ):
        pass

    assert f"another run is writing to {tmp_path}" in str(raised.value)


def test_the_lock_is_free_once_its_holder_lets_it_go(tmp_path: Path) -> None:
    with write_lock(location=tmp_path):
        pass

    with write_lock(location=tmp_path):
        assert (tmp_path / LOCK).is_file()


def test_the_lock_is_freed_by_an_error_in_its_holder(tmp_path: Path) -> None:
    with pytest.raises(_HolderError), write_lock(location=tmp_path):
        raise _HolderError

    with write_lock(location=tmp_path):
        pass


def test_one_location_does_not_lock_another(tmp_path: Path) -> None:
    with write_lock(location=tmp_path / "one"), write_lock(location=tmp_path / "two"):
        pass


def test_the_lock_file_is_the_writers_alone(tmp_path: Path) -> None:
    with write_lock(location=tmp_path / "space"):
        mode = stat.S_IMODE((tmp_path / "space" / LOCK).stat().st_mode)

    assert mode & ~PRIVATE == 0

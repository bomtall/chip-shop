import hashlib
import os
import signal
import subprocess
import sys
import threading
from typing import TYPE_CHECKING

import pytest

from fryer.core.ids import ContentHash
from fryer.store import raw
from fryer.store.files import READ_ONLY
from fryer.store.interface import StoreError
from fryer.store.raw import RawStore

if TYPE_CHECKING:
    from pathlib import Path

DATA = b"a,b\n1,2\n"
# Stores one file from the paths it is given, as a fetch in another process would
PUT = (
    "import sys; from pathlib import Path; from fryer.store.raw import RawStore;"
    " RawStore(root=Path(sys.argv[1])).put(source=Path(sys.argv[2]))"
)
# More than one read, so the first piece reaches the file and the next waits
PIECE = b"x" * (raw.CHUNK + 1)


class DiskFullError(OSError):
    pass


def _file(*, directory: Path, data: bytes) -> Path:
    path = directory / "download"
    path.write_bytes(data)
    return path


def _names(*, directory: Path) -> list[str]:
    return sorted(path.name for path in directory.iterdir())


def _read(*, store: RawStore, content: ContentHash) -> bytes:
    with store.open(content=content) as stream:
        return stream.read()


def test_raw_is_named_by_the_sha256_of_its_bytes_and_reads_back(
    tmp_path: Path,
) -> None:
    store = RawStore(root=tmp_path / "open")

    content = store.put(source=_file(directory=tmp_path, data=DATA))

    assert content == hashlib.sha256(DATA).hexdigest()
    assert _names(directory=tmp_path / "open" / "raw") == [content]
    assert _read(store=store, content=content) == DATA


def test_a_file_is_hashed_a_piece_at_a_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(raw, "CHUNK", 3)
    store = RawStore(root=tmp_path / "open")

    content = store.put(source=_file(directory=tmp_path, data=DATA))

    assert content == hashlib.sha256(DATA).hexdigest()
    assert _read(store=store, content=content) == DATA


def test_a_file_stored_twice_is_one_object_written_once(tmp_path: Path) -> None:
    store = RawStore(root=tmp_path / "open")
    first = store.put(source=_file(directory=tmp_path, data=DATA))
    written = (tmp_path / "open" / "raw" / first).stat()

    second = store.put(source=_file(directory=tmp_path, data=DATA))

    assert first == second
    assert _names(directory=tmp_path / "open" / "raw") == [first]
    assert (tmp_path / "open" / "raw" / first).stat().st_ino == written.st_ino
    assert _names(directory=tmp_path / "open" / "tmp") == []


def test_an_object_cannot_be_written_to(tmp_path: Path) -> None:
    store = RawStore(root=tmp_path / "open")

    content = store.put(source=_file(directory=tmp_path, data=DATA))

    mode = (tmp_path / "open" / "raw" / content).stat().st_mode
    assert mode & 0o777 == READ_ONLY


def test_unknown_raw_is_refused(tmp_path: Path) -> None:
    store = RawStore(root=tmp_path / "open")

    with pytest.raises(StoreError) as raised:
        store.open(content=ContentHash("0" * 64))

    assert "no raw object" in str(raised.value)


def test_it_holds_only_what_it_stored(tmp_path: Path) -> None:
    store = RawStore(root=tmp_path / "open")

    kept = store.put(source=_file(directory=tmp_path, data=DATA))

    assert store.holds(content=kept)
    assert not store.holds(content=ContentHash("0" * 64))


def test_holding_refuses_a_name_that_is_not_a_sha256(tmp_path: Path) -> None:
    store = RawStore(root=tmp_path / "open")

    with pytest.raises(StoreError) as raised:
        store.holds(content=ContentHash("../" + "0" * 61))

    assert "is not a SHA-256 in lower-case hex" in str(raised.value)


@pytest.mark.parametrize(
    "content",
    ["../" + "0" * 61, "A" * 64, "0" * 63],
    ids=["a path", "upper case", "too short"],
)
def test_a_name_that_is_not_a_sha256_is_refused(tmp_path: Path, content: str) -> None:
    store = RawStore(root=tmp_path / "open")

    with pytest.raises(StoreError) as raised:
        store.open(content=ContentHash(content))

    assert "is not a SHA-256 in lower-case hex" in str(raised.value)


def test_a_failed_write_leaves_no_trace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(handle: int) -> None:
        msg = f"disk full writing {handle}"
        raise DiskFullError(msg)

    monkeypatch.setattr(os, "fsync", fail)
    store = RawStore(root=tmp_path / "open")

    with pytest.raises(DiskFullError):
        store.put(source=_file(directory=tmp_path, data=DATA))

    assert _names(directory=tmp_path / "open" / "raw") == []
    assert _names(directory=tmp_path / "open" / "tmp") == []


def test_a_missing_source_leaves_no_trace(tmp_path: Path) -> None:
    store = RawStore(root=tmp_path / "open")

    with pytest.raises(FileNotFoundError):
        store.put(source=tmp_path / "missing")

    assert _names(directory=tmp_path / "open" / "tmp") == []


def _written_so_far(*, directory: Path) -> int:
    # Waits for the writer to put some bytes in its temporary file
    for _ in range(1000):
        sizes = [path.stat().st_size for path in directory.glob("*")]
        if any(sizes):
            return max(sizes)
        threading.Event().wait(0.01)
    return 0


def _feed(*, source: Path, writer: subprocess.Popen[bytes]) -> int:
    # Opened without waiting, since a plain open waits for ever for a reader,
    # and a writer that died before it opened the pipe would hang the tests
    for _ in range(1000):
        assert writer.poll() is None, "the writer stopped before it read anything"
        try:
            handle = os.open(source, os.O_WRONLY | os.O_NONBLOCK)
        except OSError:
            # No reader yet: the writer is still starting
            threading.Event().wait(0.01)
        else:
            os.set_blocking(handle, True)
            return handle
    pytest.fail("the writer never opened the pipe")


def test_a_write_killed_part_way_leaves_nothing_in_raw(tmp_path: Path) -> None:
    root = tmp_path / "open"
    source = tmp_path / "download"
    # A pipe, so the writer is part way through when it is killed
    os.mkfifo(source)
    writer = subprocess.Popen([sys.executable, "-c", PUT, str(root), str(source)])  # noqa: S603 - this Python, running a fixed script
    try:
        with os.fdopen(_feed(source=source, writer=writer), "wb") as feeding:
            feeding.write(PIECE)
            feeding.flush()
            assert _written_so_far(directory=root / "tmp") > 0
            writer.send_signal(signal.SIGKILL)
            writer.wait()
    finally:
        writer.kill()
        writer.wait()

    assert writer.returncode == -signal.SIGKILL
    assert _names(directory=root / "raw") == []
    assert len(_names(directory=root / "tmp")) == 1


def test_sweeping_clears_what_a_killed_write_left_and_keeps_raw(
    tmp_path: Path,
) -> None:
    store = RawStore(root=tmp_path / "open")
    kept = store.put(source=_file(directory=tmp_path, data=DATA))
    leftover = tmp_path / "open" / "tmp" / "tmpkilled"
    leftover.write_bytes(b"half")

    store.sweep()

    assert not leftover.parent.exists()
    assert _names(directory=tmp_path / "open" / "raw") == [kept]
    assert _read(store=store, content=kept) == DATA
    again = store.put(source=_file(directory=tmp_path, data=b"later"))
    assert _read(store=store, content=again) == b"later"


def test_sweeping_a_store_never_written_to_does_nothing(tmp_path: Path) -> None:
    RawStore(root=tmp_path / "open").sweep()

    assert not (tmp_path / "open").exists()

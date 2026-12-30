import json
import os
import threading
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from fryer.core.ids import ContentHash, RunId
from fryer.store import files as files_module
from fryer.store.files import READ_ONLY, point
from fryer.store.interface import KeyRef, StoreError
from fryer.store.manifests import Manifests
from tests.store.files import DiskFullError, RenameError, fail_to_rename

if TYPE_CHECKING:
    from collections.abc import Mapping

SALES = KeyRef(asset="example.sales", key="2024")
SALES_2025 = KeyRef(asset="example.sales", key="2025")
RAW_SALES = KeyRef(asset="raw.example.sales", key="2024")
FIRST, SECOND = RunId("20261011T020000Z-4f2a"), RunId("20261012T020000Z-9c1d")
OLD, NEW = ContentHash("a" * 64), ContentHash("b" * 64)


def _manifests(*, tmp_path: Path) -> Manifests:
    return Manifests(root=tmp_path / "open")


def _refusal(*, manifests: Manifests, run: RunId) -> str:
    with pytest.raises(StoreError) as raised:
        manifests.publish(run=run, pointers={SALES: OLD})
    return str(raised.value)


def test_nothing_is_published_at_first(tmp_path: Path) -> None:
    assert _manifests(tmp_path=tmp_path).resolve(asset=SALES.asset, at=None) == {}


def test_published_keys_resolve_now_and_as_of_their_run(tmp_path: Path) -> None:
    manifests = _manifests(tmp_path=tmp_path)

    manifests.publish(run=FIRST, pointers={SALES: OLD, SALES_2025: NEW})

    expected = {"2024": OLD, "2025": NEW}
    assert manifests.resolve(asset=SALES.asset, at=None) == expected
    assert manifests.resolve(asset=SALES.asset, at=FIRST) == expected


def test_publishing_keeps_keys_it_does_not_name(tmp_path: Path) -> None:
    manifests = _manifests(tmp_path=tmp_path)
    manifests.publish(run=FIRST, pointers={SALES: OLD})

    manifests.publish(run=SECOND, pointers={SALES_2025: NEW, RAW_SALES: NEW})

    assert manifests.resolve(asset=SALES.asset, at=None) == {"2024": OLD, "2025": NEW}
    assert manifests.resolve(asset=RAW_SALES.asset, at=None) == {"2024": NEW}


def test_a_rollback_publishes_an_earlier_snapshot_whole_as_its_own(
    tmp_path: Path,
) -> None:
    manifests = _manifests(tmp_path=tmp_path)
    manifests.publish(run=FIRST, pointers={SALES: OLD})
    manifests.publish(run=SECOND, pointers={SALES: NEW, SALES_2025: NEW})
    third = RunId("20261013T020000Z-0b7e")

    manifests.roll_back(run=third, to=FIRST)

    # The key published since is gone with the rest, not kept as a publish keeps it
    assert manifests.snapshot(at=None) == {SALES: OLD}
    assert manifests.is_current(run=third)
    assert manifests.snapshot(at=SECOND) == {SALES: NEW, SALES_2025: NEW}


def test_an_earlier_run_is_read_as_it_was(tmp_path: Path) -> None:
    manifests = _manifests(tmp_path=tmp_path)
    manifests.publish(run=FIRST, pointers={SALES: OLD})

    manifests.publish(run=SECOND, pointers={SALES: NEW})

    assert manifests.resolve(asset=SALES.asset, at=None) == {"2024": NEW}
    assert manifests.resolve(asset=SALES.asset, at=FIRST) == {"2024": OLD}


def test_current_is_a_relative_link_to_the_newest_manifest(tmp_path: Path) -> None:
    manifests = _manifests(tmp_path=tmp_path)
    manifests.publish(run=FIRST, pointers={SALES: OLD})

    manifests.publish(run=SECOND, pointers={SALES: NEW})

    current = tmp_path / "open" / "current"
    assert current.readlink() == Path("manifests") / f"{SECOND}.json"
    assert list((tmp_path / "open" / "tmp").iterdir()) == []


def test_a_manifest_is_sorted_and_read_only(tmp_path: Path) -> None:
    manifests = _manifests(tmp_path=tmp_path)

    manifests.publish(run=FIRST, pointers={RAW_SALES: OLD, SALES_2025: NEW, SALES: OLD})

    path = tmp_path / "open" / "manifests" / f"{FIRST}.json"
    written = json.loads(path.read_text(encoding="utf-8"))
    assert written == {
        "run": FIRST,
        "pointers": {
            "example.sales": {"2024": OLD, "2025": NEW},
            "raw.example.sales": {"2024": OLD},
        },
    }
    # Compared as lists, since comparing dicts ignores their order
    assert list(written["pointers"]) == ["example.sales", "raw.example.sales"]
    assert list(written["pointers"]["example.sales"]) == ["2024", "2025"]
    assert path.stat().st_mode & 0o777 == READ_ONLY


def test_a_run_publishes_once(tmp_path: Path) -> None:
    manifests = _manifests(tmp_path=tmp_path)
    manifests.publish(run=FIRST, pointers={SALES: OLD})

    with pytest.raises(StoreError) as raised:
        manifests.publish(run=FIRST, pointers={SALES: NEW})

    assert "has already published" in str(raised.value)
    assert manifests.resolve(asset=SALES.asset, at=None) == {"2024": OLD}


def test_an_unknown_run_is_refused(tmp_path: Path) -> None:
    with pytest.raises(StoreError) as raised:
        _manifests(tmp_path=tmp_path).resolve(asset=SALES.asset, at=FIRST)

    assert "published no snapshot" in str(raised.value)


@pytest.mark.parametrize(
    "run",
    ["../run", "a/b", ".hidden", "", "run 1"],
    ids=["a parent", "a folder", "a dot", "empty", "a space"],
)
def test_a_run_id_that_cannot_name_a_file_is_refused(tmp_path: Path, run: str) -> None:
    manifests = _manifests(tmp_path=tmp_path)

    published = _refusal(manifests=manifests, run=RunId(run))
    with pytest.raises(StoreError) as raised:
        manifests.resolve(asset=SALES.asset, at=RunId(run))

    expected = "cannot name a file: a run id is letters, digits and -"
    assert expected in published
    assert expected in str(raised.value)
    assert not (tmp_path / "open").exists()


def test_a_failed_swap_publishes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifests = _manifests(tmp_path=tmp_path)
    manifests.publish(run=FIRST, pointers={SALES: OLD})
    monkeypatch.setattr(Path, "replace", fail_to_rename)

    with pytest.raises(RenameError):
        manifests.publish(run=SECOND, pointers={SALES: NEW})

    assert manifests.resolve(asset=SALES.asset, at=None) == {"2024": OLD}
    with pytest.raises(StoreError) as raised:
        manifests.resolve(asset=SALES.asset, at=SECOND)
    assert "published no snapshot" in str(raised.value)
    assert list((tmp_path / "open" / "tmp").iterdir()) == []
    monkeypatch.undo()
    manifests.publish(run=SECOND, pointers={SALES: NEW})
    assert manifests.resolve(asset=SALES.asset, at=None) == {"2024": NEW}


def test_a_failed_first_publish_publishes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifests = _manifests(tmp_path=tmp_path)
    monkeypatch.setattr(Path, "replace", fail_to_rename)

    with pytest.raises(RenameError):
        manifests.publish(run=FIRST, pointers={SALES: OLD})

    assert manifests.resolve(asset=SALES.asset, at=None) == {}
    assert list((tmp_path / "open" / "manifests").iterdir()) == []


def test_a_publish_that_fails_after_the_swap_stays_published(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifests = _manifests(tmp_path=tmp_path)
    manifests.publish(run=FIRST, pointers={SALES: OLD})
    root = tmp_path / "open"
    real_sync = files_module.sync

    def fail_on_the_root(*, directory: Path) -> None:
        if directory == root:
            msg = f"cannot sync {directory}"
            raise DiskFullError(msg)
        real_sync(directory=directory)

    # The swap syncs the root from files, where current is pointed
    monkeypatch.setattr(files_module, "sync", fail_on_the_root)

    with pytest.raises(DiskFullError):
        manifests.publish(run=SECOND, pointers={SALES: NEW})

    # current already named it, so it stays, rather than point at nothing
    assert manifests.resolve(asset=SALES.asset, at=None) == {"2024": NEW}
    assert manifests.resolve(asset=SALES.asset, at=SECOND) == {"2024": NEW}


def _killed_before_the_swap(*, tmp_path: Path) -> Manifests:
    # SECOND linked to its name, current still naming FIRST, as a publish
    # killed outright between the two leaves them
    manifests = _manifests(tmp_path=tmp_path)
    manifests.publish(run=FIRST, pointers={SALES: OLD})
    manifests.publish(run=SECOND, pointers={SALES: NEW})
    root = tmp_path / "open"
    point(
        current=root / "current",
        target=Path("manifests") / f"{FIRST}.json",
        tmp=root / "tmp",
    )
    return manifests


def test_a_manifest_current_never_named_is_discarded(tmp_path: Path) -> None:
    manifests = _killed_before_the_swap(tmp_path=tmp_path)
    assert not manifests.is_current(run=SECOND)

    manifests.discard(run=SECOND)

    assert not manifests.published(run=SECOND)
    assert manifests.resolve(asset=SALES.asset, at=None) == {"2024": OLD}
    assert manifests.is_current(run=FIRST)


def test_discarding_a_manifest_already_gone_changes_nothing(tmp_path: Path) -> None:
    manifests = _killed_before_the_swap(tmp_path=tmp_path)
    manifests.discard(run=SECOND)

    manifests.discard(run=SECOND)

    assert manifests.runs() == (FIRST,)


def test_each_run_with_a_manifest_is_listed_and_nothing_else(tmp_path: Path) -> None:
    manifests = _killed_before_the_swap(tmp_path=tmp_path)
    folder = tmp_path / "open" / "manifests"
    # Names no run could have, so nothing retention may take for a manifest
    for name in ("notes.txt", ".json", "a.b.json"):
        (folder / name).write_text("{}", encoding="utf-8")

    assert manifests.runs() == (FIRST, SECOND)


def test_no_run_is_listed_before_anything_is_published(tmp_path: Path) -> None:
    assert _manifests(tmp_path=tmp_path).runs() == ()


def test_the_manifest_readers_see_is_never_discarded(tmp_path: Path) -> None:
    manifests = _killed_before_the_swap(tmp_path=tmp_path)

    with pytest.raises(StoreError) as raised:
        manifests.discard(run=FIRST)

    assert "is the snapshot readers see" in str(raised.value)
    assert manifests.resolve(asset=SALES.asset, at=FIRST) == {"2024": OLD}


def test_a_failed_manifest_write_leaves_no_trace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifests = _manifests(tmp_path=tmp_path)
    manifests.publish(run=FIRST, pointers={SALES: OLD})

    def fail(handle: int) -> None:
        msg = f"disk full writing {handle}"
        raise DiskFullError(msg)

    monkeypatch.setattr(os, "fsync", fail)

    with pytest.raises(DiskFullError):
        manifests.publish(run=SECOND, pointers={SALES: NEW})

    assert [path.name for path in (tmp_path / "open" / "manifests").iterdir()] == [
        f"{FIRST}.json"
    ]
    assert list((tmp_path / "open" / "tmp").iterdir()) == []
    assert manifests.resolve(asset=SALES.asset, at=None) == {"2024": OLD}


def test_a_store_that_cannot_be_read_is_not_taken_for_an_empty_one(
    tmp_path: Path,
) -> None:
    manifests = _manifests(tmp_path=tmp_path)
    manifests.publish(run=FIRST, pointers={SALES: OLD})
    root = tmp_path / "open"
    root.chmod(0o000)
    try:
        with pytest.raises(PermissionError):
            manifests.resolve(asset=SALES.asset, at=None)
        with pytest.raises(PermissionError):
            manifests.publish(run=SECOND, pointers={SALES_2025: NEW})
    finally:
        root.chmod(0o700)

    assert manifests.resolve(asset=SALES.asset, at=None) == {"2024": OLD}


def test_current_pointing_at_a_missing_manifest_is_refused(tmp_path: Path) -> None:
    manifests = _manifests(tmp_path=tmp_path)
    manifests.publish(run=FIRST, pointers={SALES: OLD})
    (tmp_path / "open" / "manifests" / f"{FIRST}.json").unlink()

    with pytest.raises(StoreError) as raised:
        manifests.resolve(asset=SALES.asset, at=None)

    assert "current points at a manifest that is not there" in str(raised.value)


def test_a_file_that_is_not_a_manifest_is_refused(tmp_path: Path) -> None:
    manifests = _manifests(tmp_path=tmp_path)
    folder = tmp_path / "open" / "manifests"
    folder.mkdir(parents=True)
    (folder / f"{FIRST}.json").write_text('{"run": "x"}', encoding="utf-8")

    with pytest.raises(StoreError) as raised:
        manifests.resolve(asset=SALES.asset, at=FIRST)

    assert f"{FIRST}.json is not a manifest" in str(raised.value)


def test_a_reader_sees_all_old_or_all_new_during_a_publish(tmp_path: Path) -> None:
    # Many keys, so a manifest takes long enough to write that a reader would
    # catch one half written, or a moment with no current, if a publish let it
    manifests = _manifests(tmp_path=tmp_path)
    keys = [KeyRef(asset=SALES.asset, key=str(year)) for year in range(2000)]
    runs = [RunId(f"run-{number}") for number in range(30)]
    contents = [ContentHash(f"{number:064x}") for number in range(len(runs))]
    manifests.publish(run=runs[0], pointers=dict.fromkeys(keys, contents[0]))
    seen: list[Mapping[str, ContentHash]] = []
    failures: list[StoreError] = []
    done = threading.Event()

    def read() -> None:
        while not done.is_set():
            try:
                seen.append(manifests.resolve(asset=SALES.asset, at=None))
            except StoreError as error:
                failures.append(error)

    reader = threading.Thread(target=read)
    reader.start()
    try:
        for run, content in zip(runs[1:], contents[1:], strict=True):
            manifests.publish(run=run, pointers=dict.fromkeys(keys, content))
    finally:
        done.set()
        reader.join()

    assert failures == []
    assert len({frozenset(snapshot.values()) for snapshot in seen}) > 1
    assert all(len(snapshot) == len(keys) for snapshot in seen)
    assert all(len(set(snapshot.values())) == 1 for snapshot in seen)

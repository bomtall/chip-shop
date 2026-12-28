import math
import os
import sqlite3
import stat
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from fryer.core.ids import ContentHash, RunId
from fryer.store import files as files_module
from fryer.store import ledger as ledger_module
from fryer.store.files import READ_ONLY, READ_ONLY_FOLDER
from fryer.store.interface import StoreError
from fryer.store.ledger import (
    DATABASE,
    PRIVATE,
    PRIVATE_FOLDER,
    Ledger,
    LedgerError,
)
from fryer.store.ledger_export import (
    ROWS,
    Column,
    LedgerExportError,
    ProfileRow,
    Row,
    RunOutcome,
    RunRow,
    SnapshotEntryRow,
    StepAction,
    StepOutcome,
    StepRow,
    Table,
    VersionRow,
    VersionStatus,
    current_export,
    scan_export,
    to_frame,
)
from tests.store.sample_export import GIT_SHA, IMAGE, sample_rows, sample_tables

FIRST, SECOND = RunId("20261011T020000Z-4f2a"), RunId("20261012T020000Z-9c1d")
START = datetime(2026, 10, 11, 2, 0, 0, 123_456, tzinfo=UTC)


class RenameError(OSError):
    pass


class DiskFullError(OSError):
    pass


def _ledger(*, tmp_path: Path) -> Ledger:
    return Ledger(folder=tmp_path / "ledger")


def _root(*, tmp_path: Path) -> Path:
    return tmp_path / "open"


def _all_rows() -> list[Row]:
    return [row for rows in sample_rows().values() for row in rows]


def _run(*, run: RunId) -> RunRow:
    return RunRow(
        run=run,
        started_at=START,
        ended_at=None,
        git_sha=GIT_SHA,
        git_dirty=False,
        image_digest=IMAGE,
        outcome=RunOutcome.INTERRUPTED,
    )


def _exported(*, tmp_path: Path) -> dict[Table, pl.DataFrame]:
    frames = scan_export(path=current_export(root=_root(tmp_path=tmp_path)))
    return {table: frame.collect() for table, frame in frames.items()}


def _mode(*, path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def _fail_to_rename(self: Path, target: Path) -> Path:
    msg = f"cannot rename {self} to {target}"
    raise RenameError(msg)


def test_the_export_matches_the_schema_after_a_write(tmp_path: Path) -> None:
    ledger = _ledger(tmp_path=tmp_path)

    ledger.record(rows=_all_rows())
    ledger.export(root=_root(tmp_path=tmp_path), run=FIRST)

    exported = _exported(tmp_path=tmp_path)
    sample = sample_tables()
    assert list(exported) == list(Table)
    for table in Table:
        assert_frame_equal(exported[table], sample[table])


def test_an_empty_ledger_exports_empty_tables(tmp_path: Path) -> None:
    _ledger(tmp_path=tmp_path).export(root=_root(tmp_path=tmp_path), run=FIRST)

    exported = _exported(tmp_path=tmp_path)
    for table in Table:
        assert_frame_equal(exported[table], to_frame(row_type=ROWS[table], rows=[]))


def test_rows_are_exported_in_the_order_recorded(tmp_path: Path) -> None:
    ledger = _ledger(tmp_path=tmp_path)

    ledger.record(rows=[_run(run=SECOND)])
    ledger.record(rows=[_run(run=FIRST)])
    ledger.export(root=_root(tmp_path=tmp_path), run=FIRST)

    runs = _exported(tmp_path=tmp_path)[Table.RUNS]
    assert runs["run"].to_list() == [SECOND, FIRST]


def test_a_time_is_kept_to_the_microsecond(tmp_path: Path) -> None:
    ledger = _ledger(tmp_path=tmp_path)

    ledger.record(rows=[_run(run=FIRST)])
    ledger.export(root=_root(tmp_path=tmp_path), run=FIRST)

    assert _exported(tmp_path=tmp_path)[Table.RUNS]["started_at"].to_list() == [START]


def test_the_database_is_private_to_the_service_account(tmp_path: Path) -> None:
    _ledger(tmp_path=tmp_path).record(rows=[_run(run=FIRST)])

    assert _mode(path=tmp_path / "ledger") == PRIVATE_FOLDER
    assert _mode(path=tmp_path / "ledger" / DATABASE) == PRIVATE


def test_readers_never_open_the_database(tmp_path: Path) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    ledger.record(rows=_all_rows())
    ledger.export(root=_root(tmp_path=tmp_path), run=FIRST)
    folder = tmp_path / "ledger"

    # As it is to a reader, who is not the service account
    folder.chmod(0o000)
    try:
        # Not as root, which no permission stops
        with pytest.raises(PermissionError):
            (folder / DATABASE).open("rb")
        exported = _exported(tmp_path=tmp_path)
    finally:
        folder.chmod(0o700)

    assert_frame_equal(exported[Table.RUNS], sample_tables()[Table.RUNS])


def test_a_ledger_others_can_open_is_refused(tmp_path: Path) -> None:
    folder = tmp_path / "ledger"
    folder.mkdir(mode=0o750)
    folder.chmod(0o750)

    with pytest.raises(LedgerError) as raised:
        _ledger(tmp_path=tmp_path).record(rows=[_run(run=FIRST)])

    assert "can be opened by others (750)" in str(raised.value)
    assert not (folder / DATABASE).exists()


def test_a_refused_row_records_none_of_the_others(tmp_path: Path) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    profile = ProfileRow(
        content_hash=ContentHash("a" * 64),
        column_name="price",
        statistic="mean",
        category=None,
        value=float("nan"),
    )

    with pytest.raises(LedgerError) as raised:
        ledger.record(rows=[_run(run=FIRST), profile])
    ledger.export(root=_root(tmp_path=tmp_path), run=FIRST)

    assert "profiles.value cannot be NaN" in str(raised.value)
    assert _exported(tmp_path=tmp_path)[Table.RUNS].is_empty()


def test_a_row_with_no_table_is_refused(tmp_path: Path) -> None:
    class Other(Row):
        name: str

    with pytest.raises(LedgerError) as raised:
        _ledger(tmp_path=tmp_path).record(rows=[Other(name="other")])

    assert "the ledger has no table for a Other" in str(raised.value)


def test_a_write_refused_in_a_later_table_records_none_of_the_earlier(
    tmp_path: Path,
) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    ledger.record(rows=[_run(run=FIRST)])
    # Built without validation, so only the database can refuse it, once the
    # run before it is already inserted
    stray = ProfileRow.model_construct(
        content_hash=ContentHash("a" * 64),
        column_name=None,
        statistic="mean",
        category=None,
        value=1.0,
    )

    with pytest.raises(sqlite3.IntegrityError) as raised:
        ledger.record(rows=[_run(run=SECOND), stray])
    ledger.export(root=_root(tmp_path=tmp_path), run=FIRST)

    assert "NOT NULL constraint failed: profiles.column_name" in str(raised.value)
    assert _exported(tmp_path=tmp_path)[Table.RUNS]["run"].to_list() == [FIRST]


@pytest.mark.parametrize(
    ("value", "expected"),
    [(2**63, "runs.git_dirty"), (-(2**63) - 1, "runs.git_dirty")],
    ids=["too high", "too low"],
)
def test_a_number_that_does_not_fit_is_refused_before_anything_is_written(
    tmp_path: Path, value: int, expected: str
) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    # Copied without validation, so only the ledger can refuse it
    stray = _run(run=SECOND).model_copy(update={"git_dirty": value})

    with pytest.raises(LedgerError) as raised:
        ledger.record(rows=[_run(run=FIRST), stray])
    ledger.export(root=_root(tmp_path=tmp_path), run=FIRST)

    assert f"{expected} is {value}, which does not fit in 64 bits" in str(raised.value)
    assert _exported(tmp_path=tmp_path)[Table.RUNS].is_empty()


def test_zero_is_kept_without_a_sign(tmp_path: Path) -> None:
    # SQLite keeps no sign on zero, so neither does the export
    ledger = _ledger(tmp_path=tmp_path)
    profile = ProfileRow(
        content_hash=ContentHash("a" * 64),
        column_name="price",
        statistic="skew",
        category=None,
        value=-0.0,
    )

    ledger.record(rows=[profile])
    ledger.export(root=_root(tmp_path=tmp_path), run=FIRST)

    [value] = _exported(tmp_path=tmp_path)[Table.PROFILES]["value"].to_list()
    assert math.copysign(1.0, value) == 1.0


@pytest.mark.parametrize(
    ("column", "value", "expected"),
    [
        ("git_dirty", 2, "CHECK constraint failed"),
        ("started_at", "2026-10-11", "cannot store TEXT value in INTEGER column"),
        ("git_sha", None, "NOT NULL constraint failed"),
    ],
    ids=["not a boolean", "a wrong type", "a null"],
)
def test_the_database_refuses_what_the_export_cannot_hold(
    tmp_path: Path, column: str, value: object, expected: str
) -> None:
    _ledger(tmp_path=tmp_path).record(rows=[])

    with pytest.raises(sqlite3.IntegrityError) as raised:
        _insert_run(tmp_path=tmp_path, column=column, value=value)

    assert expected in str(raised.value)


def test_a_value_outside_a_fixed_list_is_refused_at_export(tmp_path: Path) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    ledger.record(rows=[])
    _insert_run(tmp_path=tmp_path, column="outcome", value="unknown")

    with pytest.raises(pl.exceptions.InvalidOperationError) as raised:
        ledger.export(root=_root(tmp_path=tmp_path), run=FIRST)

    assert "unknown" in str(raised.value)
    assert not (_root(tmp_path=tmp_path) / "ledger-export").exists()


def test_a_fixed_list_that_grows_keeps_the_ledger_writable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    ledger.record(rows=[_run(run=FIRST)])
    real_columns = ledger_module.columns

    def grown(*, row_type: type[Row]) -> dict[str, Column]:
        defined = real_columns(row_type=row_type)
        if "outcome" in defined:
            # As a later step adding an outcome would make it
            categories = [str(outcome) for outcome in RunOutcome] + ["abandoned"]
            defined["outcome"] = Column(dtype=pl.Enum(categories), nullable=False)
        return defined

    monkeypatch.setattr(ledger_module, "columns", grown)

    ledger.record(rows=[_run(run=SECOND)])


def _insert_run(*, tmp_path: Path, column: str, value: object) -> None:
    # Past the row classes, as only other code could write
    values = {
        "run": FIRST,
        "started_at": 0,
        "ended_at": None,
        "git_sha": GIT_SHA,
        "git_dirty": 0,
        "image_digest": None,
        "outcome": "held",
        column: value,
    }
    names = ", ".join(values)
    marks = ", ".join("?" for _ in values)
    with closing(sqlite3.connect(tmp_path / "ledger" / DATABASE)) as connection:
        connection.execute(
            f"INSERT INTO runs ({names}) VALUES ({marks})",  # noqa: S608 - the test's own names
            tuple(values.values()),
        )
        connection.commit()


def test_a_ledger_made_by_other_code_is_refused(tmp_path: Path) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    ledger.record(rows=[])
    with closing(sqlite3.connect(tmp_path / "ledger" / DATABASE)) as connection:
        connection.execute("ALTER TABLE runs ADD COLUMN extra TEXT")
        connection.execute("DROP TABLE waivers")
        connection.execute("CREATE TABLE extra (a TEXT)")
        connection.execute(
            "CREATE TRIGGER rewrite AFTER INSERT ON profiles"
            " BEGIN UPDATE profiles SET value = 42 WHERE rowid = NEW.rowid; END"
        )
        connection.commit()

    with pytest.raises(LedgerError) as raised:
        ledger.record(rows=[_run(run=FIRST)])

    refusal = str(raised.value)
    assert "is not a ledger this code can write" in refusal
    assert "no table waivers" in refusal
    assert "unexpected table extra" in refusal
    assert "unexpected trigger rewrite" in refusal
    assert "table runs is not as this code defines it" in refusal


def test_sqlite_keeping_its_own_statistics_leaves_the_ledger_writable(
    tmp_path: Path,
) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    ledger.record(rows=[_run(run=FIRST)])
    with closing(sqlite3.connect(tmp_path / "ledger" / DATABASE)) as connection:
        connection.execute("ANALYZE")
        connection.commit()

    ledger.record(rows=[_run(run=SECOND)])


def test_each_export_is_kept_and_current_names_the_newest(tmp_path: Path) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    root = _root(tmp_path=tmp_path)
    ledger.record(rows=[_run(run=FIRST)])
    ledger.export(root=root, run=FIRST)
    held = current_export(root=root)

    ledger.record(rows=[_run(run=SECOND)])
    ledger.export(root=root, run=SECOND)

    # A reader that resolved the first keeps reading the first
    first = scan_export(path=held)[Table.RUNS].collect()
    assert first["run"].to_list() == [FIRST]
    assert current_export(root=root) == root / "ledger-export" / SECOND
    runs = _exported(tmp_path=tmp_path)[Table.RUNS]
    assert runs["run"].to_list() == [FIRST, SECOND]


def test_current_is_a_relative_link_and_tmp_is_left_empty(tmp_path: Path) -> None:
    root = _root(tmp_path=tmp_path)

    _ledger(tmp_path=tmp_path).export(root=root, run=FIRST)

    assert (root / "ledger-export" / "current").readlink() == Path(FIRST)
    assert list((root / "tmp").iterdir()) == []


def test_an_export_is_read_only(tmp_path: Path) -> None:
    root = _root(tmp_path=tmp_path)

    _ledger(tmp_path=tmp_path).export(root=root, run=FIRST)

    folder = root / "ledger-export" / FIRST
    assert _mode(path=folder) == READ_ONLY_FOLDER
    files = sorted(folder.iterdir())
    assert [file.stem for file in files] == sorted(Table)
    assert {_mode(path=file) for file in files} == {READ_ONLY}


def test_a_run_exports_once(tmp_path: Path) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    root = _root(tmp_path=tmp_path)
    ledger.export(root=root, run=FIRST)
    ledger.record(rows=[_run(run=FIRST)])

    with pytest.raises(LedgerError) as raised:
        ledger.export(root=root, run=FIRST)

    assert "run 20261011T020000Z-4f2a has already exported" in str(raised.value)
    assert _exported(tmp_path=tmp_path)[Table.RUNS].is_empty()


@pytest.mark.parametrize(
    "run",
    ["../run", "a/b", ".hidden", "", "run 1"],
    ids=["a parent", "a folder", "a dot", "empty", "a space"],
)
def test_a_run_id_that_cannot_name_a_folder_is_refused(
    tmp_path: Path, run: str
) -> None:
    with pytest.raises(StoreError) as raised:
        _ledger(tmp_path=tmp_path).export(root=_root(tmp_path=tmp_path), run=RunId(run))

    assert "cannot name a file: a run id is letters, digits and -" in str(raised.value)
    assert not _root(tmp_path=tmp_path).exists()


def test_a_run_named_current_is_refused(tmp_path: Path) -> None:
    with pytest.raises(LedgerError) as raised:
        _ledger(tmp_path=tmp_path).export(
            root=_root(tmp_path=tmp_path), run=RunId("current")
        )

    assert "would take the place of the newest's link" in str(raised.value)
    assert not _root(tmp_path=tmp_path).exists()


def test_nothing_exported_yet_is_refused(tmp_path: Path) -> None:
    with pytest.raises(LedgerExportError) as raised:
        current_export(root=_root(tmp_path=tmp_path))

    assert "holds no export yet" in str(raised.value)


def test_a_failed_swap_exports_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    root = _root(tmp_path=tmp_path)
    ledger.export(root=root, run=FIRST)
    ledger.record(rows=[_run(run=SECOND)])
    monkeypatch.setattr(Path, "replace", _fail_to_rename)

    with pytest.raises(RenameError):
        ledger.export(root=root, run=SECOND)

    assert current_export(root=root) == root / "ledger-export" / FIRST
    assert not (root / "ledger-export" / SECOND).exists()
    assert list((root / "tmp").iterdir()) == []
    monkeypatch.undo()
    ledger.export(root=root, run=SECOND)
    assert current_export(root=root) == root / "ledger-export" / SECOND


def test_an_export_that_fails_after_the_swap_stays(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    root = _root(tmp_path=tmp_path)
    exports = root / "ledger-export"
    real_sync = files_module.sync

    def fail_on_the_exports(*, directory: Path) -> None:
        if directory == exports:
            msg = f"cannot sync {directory}"
            raise DiskFullError(msg)
        real_sync(directory=directory)

    # Only the swap syncs the exports from files; the move syncs them first
    monkeypatch.setattr(files_module, "sync", fail_on_the_exports)

    with pytest.raises(DiskFullError):
        ledger.export(root=root, run=FIRST)

    # current already names it, so it stays, rather than point at nothing
    assert current_export(root=root) == exports / FIRST
    assert _exported(tmp_path=tmp_path)[Table.RUNS].is_empty()


def test_a_failed_export_write_leaves_no_trace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    root = _root(tmp_path=tmp_path)

    def fail(handle: int) -> None:
        msg = f"cannot sync {handle}"
        raise DiskFullError(msg)

    monkeypatch.setattr(os, "fsync", fail)

    with pytest.raises(DiskFullError):
        ledger.export(root=root, run=FIRST)

    assert list((root / "ledger-export").iterdir()) == []
    assert list((root / "tmp").iterdir()) == []


def test_an_export_is_on_disk_before_current_names_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    root = _root(tmp_path=tmp_path)
    exports = root / "ledger-export"
    events: list[tuple[str, Path]] = []
    real_fsync, real_rename, real_replace = os.fsync, Path.rename, Path.replace

    def fsync(handle: int) -> None:
        events.append(("sync", Path(f"/proc/self/fd/{handle}").readlink()))
        real_fsync(handle)

    def rename(self: Path, target: Path) -> Path:
        events.append(("move", Path(target)))
        return real_rename(self, target)

    def replace(self: Path, target: Path) -> Path:
        events.append(("swap", Path(target)))
        return real_replace(self, target)

    monkeypatch.setattr(os, "fsync", fsync)
    monkeypatch.setattr(Path, "rename", rename)
    monkeypatch.setattr(Path, "replace", replace)

    ledger.export(root=root, run=FIRST)

    move = events.index(("move", exports / FIRST))
    swap = events.index(("swap", exports / "current"))
    before = [path for kind, path in events[:move] if kind == "sync"]
    files = [path for path in before if path.suffix == ".parquet"]
    assert sorted(path.stem for path in files) == sorted(Table)
    # The files, then the folder that names them, then the tree
    assert before[-1].name == FIRST
    assert root in before
    assert ("sync", exports) in events[move:swap]
    assert events[swap + 1 :] == [("sync", exports)]


def test_rows_read_back_as_they_were_recorded(tmp_path: Path) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    rows = sample_rows()

    ledger.record(rows=_all_rows())

    for table, row_type in ROWS.items():
        assert ledger.read(row_type=row_type) == tuple(rows[table]), table


def test_a_ledger_never_written_reads_as_empty(tmp_path: Path) -> None:
    assert _ledger(tmp_path=tmp_path).read(row_type=RunRow) == ()


def test_a_row_type_with_no_table_cannot_be_read(tmp_path: Path) -> None:
    with pytest.raises(LedgerError) as raised:
        _ledger(tmp_path=tmp_path).read(row_type=Row)

    assert "the ledger has no table for a Row" in str(raised.value)


def test_a_run_recorded_as_interrupted_is_given_its_end(tmp_path: Path) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    begun = _run(run=FIRST)
    other = _run(run=SECOND)
    ledger.record(rows=[begun, other])
    ended = begun.model_copy(
        update={"ended_at": START.replace(minute=5), "outcome": RunOutcome.SUCCEEDED}
    )

    ledger.end_run(run=ended)

    assert ledger.read(row_type=RunRow) == (ended, other)


def test_a_run_ends_once(tmp_path: Path) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    begun = _run(run=FIRST)
    ledger.record(rows=[begun])
    ended = begun.model_copy(
        update={"ended_at": START.replace(minute=5), "outcome": RunOutcome.FAILED}
    )
    ledger.end_run(run=ended)

    with pytest.raises(LedgerError) as raised:
        ledger.end_run(run=ended.model_copy(update={"outcome": RunOutcome.SUCCEEDED}))

    assert f"run {FIRST} is not recorded as running" in str(raised.value)
    assert ledger.read(row_type=RunRow) == (ended,)


def test_a_run_not_recorded_cannot_end(tmp_path: Path) -> None:
    ended = _run(run=FIRST).model_copy(
        update={"ended_at": START, "outcome": RunOutcome.SUCCEEDED}
    )

    with pytest.raises(LedgerError) as raised:
        _ledger(tmp_path=tmp_path).end_run(run=ended)

    assert f"run {FIRST} is not recorded as running" in str(raised.value)


def test_a_run_cannot_end_without_a_time(tmp_path: Path) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    ledger.record(rows=[_run(run=FIRST)])

    with pytest.raises(LedgerError) as raised:
        ledger.end_run(run=_run(run=FIRST))

    assert "cannot end without the time it ended" in str(raised.value)


def _pending() -> list[VersionRow]:
    return [
        version.model_copy(update={"status": VersionStatus.PENDING})
        for version in sample_rows()[Table.VERSIONS]
        if isinstance(version, VersionRow)
    ]


def test_publishing_marks_pending_versions_with_what_the_publish_records(
    tmp_path: Path,
) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    first, second = _pending()
    ledger.record(rows=[first, second])
    entry = SnapshotEntryRow(
        run=first.run, asset=first.asset, key=first.key, content_hash=first.content_hash
    )

    ledger.record_published(rows=[entry], versions=[first])

    published = first.model_copy(update={"status": VersionStatus.PUBLISHED})
    assert ledger.read(row_type=VersionRow) == (published, second)
    assert ledger.read(row_type=SnapshotEntryRow) == (entry,)


def test_only_a_pending_version_is_published_and_a_refusal_records_nothing(
    tmp_path: Path,
) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    first, second = _pending()
    published = second.model_copy(update={"status": VersionStatus.PUBLISHED})
    ledger.record(rows=[first, published])
    entry = SnapshotEntryRow(
        run=first.run, asset=first.asset, key=first.key, content_hash=first.content_hash
    )

    with pytest.raises(LedgerError) as raised:
        ledger.record_published(rows=[entry], versions=[first, second])

    assert f"{second.asset} {second.key} built in run {second.run}" in str(raised.value)
    assert "is not recorded as pending" in str(raised.value)
    assert ledger.read(row_type=VersionRow) == (first, published)
    assert ledger.read(row_type=SnapshotEntryRow) == ()


def test_a_rollback_rejects_what_it_withdrew_whatever_its_status(
    tmp_path: Path,
) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    first, second = _pending()
    aliased = first.model_copy(update={"status": VersionStatus.ALIASED})
    held = second.model_copy(update={"status": VersionStatus.HELD})
    third = second.model_copy(update={"run": "sample-run-3"})
    ledger.record(rows=[aliased, held, third])
    entry = SnapshotEntryRow(
        run=third.run, asset=third.asset, key=third.key, content_hash=third.content_hash
    )

    ledger.record_rolled_back(rows=[entry], published=[third], rejected=[aliased, held])

    assert ledger.read(row_type=VersionRow) == (
        first.model_copy(update={"status": VersionStatus.REJECTED}),
        second.model_copy(update={"status": VersionStatus.REJECTED}),
        third.model_copy(update={"status": VersionStatus.PUBLISHED}),
    )
    assert ledger.read(row_type=SnapshotEntryRow) == (entry,)


def test_a_rejection_of_a_version_changed_since_it_was_read_records_nothing(
    tmp_path: Path,
) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    first, _ = _pending()
    ledger.record(rows=[first])
    published = first.model_copy(update={"status": VersionStatus.PUBLISHED})
    entry = SnapshotEntryRow(
        run=first.run, asset=first.asset, key=first.key, content_hash=first.content_hash
    )

    with pytest.raises(LedgerError) as raised:
        ledger.record_rolled_back(rows=[entry], published=[], rejected=[published])

    assert "is not recorded as published, so cannot be rejected" in str(raised.value)
    assert ledger.read(row_type=VersionRow) == (first,)
    assert ledger.read(row_type=SnapshotEntryRow) == ()


def _promote_step(*, run: RunId) -> StepRow:
    return StepRow(
        run=run,
        action=StepAction.PROMOTE,
        asset="example.sales",
        key=None,
        started_at=START,
        ended_at=START,
        bytes_written=0,
        spend_gbp=0.0,
        outcome=StepOutcome.SUCCEEDED,
        error=None,
    )


def test_an_alias_marks_pending_versions_with_promotion_s_step(
    tmp_path: Path,
) -> None:
    ledger = _ledger(tmp_path=tmp_path)
    first, second = _pending()
    ledger.record(rows=[first, second])
    step = _promote_step(run=first.run)

    ledger.record_aliased(rows=[step], versions=[first])

    aliased = first.model_copy(update={"status": VersionStatus.ALIASED})
    assert ledger.read(row_type=VersionRow) == (aliased, second)
    assert ledger.read(row_type=StepRow) == (step,)
    # Decided, so a later publish of what it holds cannot mark it published
    with pytest.raises(LedgerError) as raised:
        ledger.record_published(rows=[], versions=[first])
    assert "is not recorded as pending, so cannot be published" in str(raised.value)

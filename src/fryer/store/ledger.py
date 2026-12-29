import math
import os
import shutil
import sqlite3
import stat
import tempfile
from contextlib import contextmanager, suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl

from fryer.core.problems import listed
from fryer.store.files import (
    READ_ONLY,
    READ_ONLY_FOLDER,
    is_current,
    point,
    run_name,
    sync,
)
from fryer.store.ledger_export import (
    CURRENT,
    EXPORTS,
    MIGRATIONS,
    ROWS,
    SCHEMA_VERSION,
    AddedTable,
    Column,
    Row,
    Table,
    VersionStatus,
    columns_at,
    tables_at,
    write_export,
)

if TYPE_CHECKING:
    from collections.abc import Generator, Mapping, Sequence

    from fryer.core.ids import RunId
    from fryer.store.ledger_export import RunRow, VersionRow

DATABASE = "ledger.sqlite"
# Only the service account may enter the folder or open the file, so no reader
# can open the database; readers have the exports
PRIVATE_FOLDER = 0o700
PRIVATE = 0o600
OTHERS = 0o077
# Times are kept as whole microseconds since this, as the export holds them
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MICROSECOND = timedelta(microseconds=1)
# What an INTEGER column, and the export's Int64, can hold
LOWEST, HIGHEST = -(2**63), 2**63 - 1
# The statuses a version moves to only from pending
FROM_PENDING = frozenset({VersionStatus.PUBLISHED, VersionStatus.ALIASED})
# How each export column type is kept in SQLite, whose STRICT tables refuse a
# value of any other type
_STORED: dict[type[pl.DataType], str] = {
    pl.String: "TEXT",
    pl.Enum: "TEXT",
    pl.Int64: "INTEGER",
    pl.Boolean: "INTEGER",
    pl.Datetime: "INTEGER",
    pl.Float64: "REAL",
}
# How each is read back, before it is cast to its export type
_READ: dict[type[pl.DataType], pl.DataType] = {
    pl.String: pl.String(),
    pl.Enum: pl.String(),
    pl.Int64: pl.Int64(),
    pl.Boolean: pl.Int64(),
    pl.Datetime: pl.Int64(),
    pl.Float64: pl.Float64(),
}


class LedgerError(Exception):
    pass


class Ledger:
    # The database a run records into as it goes: one file, private to the
    # service account, with a table for each table of the export and the same
    # columns. Readers never open it; they read its exports, written whole

    def __init__(self, *, folder: Path) -> None:
        self._folder = folder
        self._database = folder / DATABASE

    def record(self, *, rows: Sequence[Row]) -> None:
        # Checked whole before anything is written, and written in one
        # transaction, so a refused row records none of the others
        self._record_marked(rows=rows, marked={})

    def read[R: Row](self, *, row_type: type[R]) -> tuple[R, ...]:
        # In the order recorded, as the export holds them; what the planner
        # judges by, which an interrupted run never exported
        table = _table_of(row_type=row_type)
        with self._connected() as connection:
            frame = _table(connection=connection, table=table)
        return tuple(
            row_type.model_validate(row) for row in frame.iter_rows(named=True)
        )

    def end_run(self, *, run: RunRow) -> None:
        # The one row that changes: a run is recorded as interrupted when it
        # starts, so one killed part way says so, and given its end once it has
        # one. Every other row is only ever added
        if run.ended_at is None:
            msg = f"run {run.run} cannot end without the time it ended"
            raise LedgerError(msg)
        with self._connected() as connection:
            ended = connection.execute(
                f'UPDATE "{Table.RUNS}" SET "ended_at" = ?, "outcome" = ?'  # noqa: S608 - names are the code's own; values are bound
                ' WHERE "run" = ? AND "ended_at" IS NULL',
                (
                    _value(table=Table.RUNS, name="ended_at", value=run.ended_at),
                    run.outcome,
                    run.run,
                ),
            )
            if ended.rowcount != 1:
                msg = f"run {run.run} is not recorded as running, so cannot end"
                raise LedgerError(msg)
            connection.commit()

    def record_published(
        self, *, rows: Sequence[Row], versions: Sequence[VersionRow]
    ) -> None:
        # A version is recorded pending as soon as it is built, so a run killed
        # before it publishes loses none of its work, and is marked published
        # with the rest of what a publish records, in one transaction, so the
        # ledger never holds a snapshot without its versions' change
        self._record_marked(rows=rows, marked={VersionStatus.PUBLISHED: versions})

    def record_aliased(
        self, *, rows: Sequence[Row], versions: Sequence[VersionRow]
    ) -> None:
        # Promotion's decision for an asset, with the versions it found rebuilt
        # to what readers see, marked aliased in the same transaction, so a
        # later publish of that content does not mark them published
        self._record_marked(rows=rows, marked={VersionStatus.ALIASED: versions})

    def record_rolled_back(
        self,
        *,
        rows: Sequence[Row],
        published: Sequence[VersionRow],
        rejected: Sequence[VersionRow],
    ) -> None:
        # A rollback's publish, recorded as any publish is, with every version
        # holding what it withdrew marked rejected, whatever its status, in the
        # same transaction, so the ledger never holds the snapshot without them
        self._record_marked(
            rows=rows,
            marked={
                VersionStatus.PUBLISHED: published,
                VersionStatus.REJECTED: rejected,
            },
        )

    def _record_marked(
        self,
        *,
        rows: Sequence[Row],
        marked: Mapping[VersionStatus, Sequence[VersionRow]],
    ) -> None:
        stored = _stored(rows=rows)
        with self._connected() as connection:
            for table, values in stored.items():
                connection.executemany(_insert(table=table), values)
            for status, versions in marked.items():
                for version in versions:
                    _mark(connection=connection, version=version, status=status)
            connection.commit()

    def export(self, *, root: Path, run: RunId) -> None:
        # Into the access class's tree: written under tmp/, synced, moved to
        # ledger-export/<run>, then pointed to by current
        name = run_name(run=run)
        if name == CURRENT:
            msg = f"a run named {CURRENT} would take the place of the newest's link"
            raise LedgerError(msg)
        exports = root / EXPORTS
        target = exports / name
        current = exports / CURRENT
        tmp = root / "tmp"
        with self._connected() as connection:
            tables = _tables(connection=connection)
        exports.mkdir(parents=True, exist_ok=True)
        tmp.mkdir(parents=True, exist_ok=True)
        # The swap syncs ledger-export/, but not the tree that names it
        sync(directory=root)
        # Only the run holding the single-writer lock exports, so none can
        # appear between this and the move
        if target.exists():
            msg = f"run {run} has already exported"
            raise LedgerError(msg)
        folder = Path(tempfile.mkdtemp(dir=tmp))
        try:
            written = folder / name
            write_export(path=written, tables=tables)
            for file in written.iterdir():
                _seal(file=file)
            sync(directory=written)
            written.rename(target)
            try:
                sync(directory=exports)
                # After the move, since a folder can be moved only while it
                # can be written to
                target.chmod(READ_ONLY_FOLDER)
                point(current=current, target=Path(name), tmp=tmp)
            except BaseException:
                # An export that raises exports nothing, so the run can try
                # again; unless current names it already, as it does when only
                # the last sync failed
                if not is_current(current=current, target=Path(name)):
                    _remove(folder=target)
                raise
        finally:
            _remove(folder=folder)

    @contextmanager
    def _connected(self) -> Generator[sqlite3.Connection]:
        self._folder.mkdir(mode=PRIVATE_FOLDER, parents=True, exist_ok=True)
        mode = stat.S_IMODE(self._folder.stat().st_mode)
        if mode & OTHERS:
            msg = (
                f"{self._folder} can be opened by others ({mode:o}),"
                " but the ledger is private to the service account"
            )
            raise LedgerError(msg)
        # Made private before SQLite first opens it, which gives its journal
        # the same mode
        with suppress(FileExistsError):
            os.close(os.open(self._database, os.O_CREAT | os.O_EXCL, PRIVATE))
        # Not autocommit: what is not committed is rolled back when it closes,
        # and every read in one connection sees one state of the ledger
        connection = sqlite3.connect(self._database, autocommit=False)
        try:
            _prepare(connection=connection, database=self._database)
            yield connection
        finally:
            connection.close()


def _mark(
    *, connection: sqlite3.Connection, version: VersionRow, status: VersionStatus
) -> None:
    # Published or aliased only while pending; rejected from the status it was
    # read with, whatever that is, so one changed since is refused, not marked over
    was = VersionStatus.PENDING if status in FROM_PENDING else version.status
    changed = connection.execute(
        f'UPDATE "{Table.VERSIONS}" SET "status" = ?'  # noqa: S608 - names are the code's own; values are bound
        ' WHERE "run" = ? AND "asset" = ? AND "key" = ?'
        ' AND "data_id" = ? AND "content_hash" = ? AND "status" = ?',
        (
            status,
            version.run,
            version.asset,
            version.key,
            version.data_id,
            version.content_hash,
            was,
        ),
    )
    if changed.rowcount != 1:
        msg = (
            f"{version.asset} {version.key} built in run {version.run}"
            f" is not recorded as {was}, so cannot be {status}"
        )
        # Not committed, so nothing of the call is kept
        raise LedgerError(msg)


def _prepare(*, connection: sqlite3.Connection, database: Path) -> None:
    # Every table, index, view and trigger, since a trigger could rewrite rows
    # as they are recorded; but not SQLite's own, such as the statistics that
    # ANALYZE keeps, which no other code can name
    found = {
        name: (kind, sql)
        for kind, name, sql in connection.execute(
            "SELECT type, name, sql FROM sqlite_schema"
        ).fetchall()
        if not name.startswith("sqlite_")
    }
    if not found:
        for table in Table:
            connection.execute(_definition(table=table, version=SCHEMA_VERSION))
        _set_version(connection=connection, version=SCHEMA_VERSION)
        connection.commit()
        return
    # A ledger made before the schema version was kept is at version 0, as
    # SQLite starts every database there
    (version,) = connection.execute("PRAGMA user_version").fetchone()
    if version > SCHEMA_VERSION:
        msg = (
            f"{database} is at version {version} of the ledger's schema,"
            f" made by newer code than this, which writes up to {SCHEMA_VERSION}"
        )
        raise LedgerError(msg)
    _check(found=found, version=version, database=database)
    if version == SCHEMA_VERSION:
        return
    # In the transaction of whatever opened it, which only the holder of the
    # single-writer lock does, and committed whole, so a ledger is never left
    # part way between two versions
    for made, migration in enumerate(MIGRATIONS[version:], start=version + 1):
        if isinstance(migration, AddedTable):
            # As it was at the version that added it, so a later migration
            # adds its own columns to it
            connection.execute(_definition(table=migration.table, version=made))
            continue
        defined = columns_at(table=migration.table, version=SCHEMA_VERSION)
        for name in migration.columns:
            added = _column_definition(name=name, column=defined[name])
            connection.execute(f'ALTER TABLE "{migration.table}" ADD COLUMN {added}')
    _set_version(connection=connection, version=SCHEMA_VERSION)
    connection.commit()


def _check(
    *, found: Mapping[str, tuple[str, str]], version: int, database: Path
) -> None:
    # A ledger made by other code is refused, not written into: rows of
    # another shape would be exported as this one
    expected = {
        str(table): ("table", _definition(table=table, version=version))
        for table in tables_at(version=version)
    }
    problems = [f"no table {name}" for name in expected if name not in found]
    problems += [
        f"unexpected {kind} {name}"
        for name, (kind, _) in found.items()
        if name not in expected
    ]
    problems += [
        f"table {name} is not as this code defines it at version {version}"
        for name, definition in expected.items()
        if name in found and found[name] != definition
    ]
    if problems:
        heading = f"{database} is not a ledger this code can write"
        raise LedgerError(listed(heading=heading, problems=problems))


def _set_version(*, connection: sqlite3.Connection, version: int) -> None:
    # A pragma takes no bound value; the version is the code's own number
    connection.execute(f"PRAGMA user_version = {version:d}")


def _definition(*, table: Table, version: int) -> str:
    # As SQLite keeps a table's text once its migrations have added columns
    # to its end, so a ledger migrated and one made new read the same
    defined = columns_at(table=table, version=version)
    listed = ", ".join(
        _column_definition(name=name, column=column) for name, column in defined.items()
    )
    return f'CREATE TABLE "{table}" ({listed}) STRICT'


def _column_definition(*, name: str, column: Column) -> str:
    kind = column.dtype.base_type()
    parts = [f'"{name}"', _STORED[kind]]
    if not column.nullable:
        parts.append("NOT NULL")
    if kind is pl.Boolean:
        parts.append(f'CHECK ("{name}" IN (0, 1))')
    # A fixed list is not checked here: its values are refused when a row is
    # made and again when it is exported, and a list that grows, as the
    # validators do, would otherwise make every ledger made before unwritable
    return " ".join(parts)


def _insert(*, table: Table) -> str:
    names = list(ROWS[table].model_fields)
    listed = ", ".join(f'"{name}"' for name in names)
    marks = ", ".join("?" for _ in names)
    return f'INSERT INTO "{table}" ({listed}) VALUES ({marks})'  # noqa: S608 - names are the code's own; values are bound


def _table_of(*, row_type: type[Row]) -> Table:
    tables = {each: table for table, each in ROWS.items()}
    if row_type not in tables:
        msg = f"the ledger has no table for a {row_type.__name__}"
        raise LedgerError(msg)
    return tables[row_type]


def _stored(*, rows: Sequence[Row]) -> dict[Table, list[tuple[object, ...]]]:
    stored: dict[Table, list[tuple[object, ...]]] = {}
    for row in rows:
        table = _table_of(row_type=type(row))
        values = tuple(
            _value(table=table, name=name, value=getattr(row, name))
            for name in ROWS[table].model_fields
        )
        stored.setdefault(table, []).append(values)
    return stored


def _value(*, table: Table, name: str, value: object) -> object:
    if isinstance(value, datetime):
        return (value - EPOCH) // MICROSECOND
    # Refused here, before anything is written, rather than inside SQLite
    if isinstance(value, int) and not LOWEST <= value <= HIGHEST:
        msg = f"{table}.{name} is {value}, which does not fit in 64 bits"
        raise LedgerError(msg)
    # SQLite keeps NaN as null, so it would be exported as a missing value, or
    # refused far from its cause where a column may not be null
    if isinstance(value, float) and math.isnan(value):
        msg = f"{table}.{name} cannot be NaN; None is a missing value"
        raise LedgerError(msg)
    return value


def _tables(*, connection: sqlite3.Connection) -> dict[Table, pl.DataFrame]:
    return {table: _table(connection=connection, table=table) for table in Table}


def _table(*, connection: sqlite3.Connection, table: Table) -> pl.DataFrame:
    defined = columns_at(table=table, version=SCHEMA_VERSION)
    listed = ", ".join(f'"{name}"' for name in defined)
    # In the order recorded, so the same ledger is always the same export
    rows = connection.execute(
        f'SELECT {listed} FROM "{table}" ORDER BY rowid'  # noqa: S608 - names are the code's own
    ).fetchall()
    read = {name: _READ[column.dtype.base_type()] for name, column in defined.items()}
    frame = pl.DataFrame(rows, schema=read, orient="row")
    # Strict, so a value outside a fixed list fails here rather than be written
    return frame.with_columns(
        pl.col(name).cast(column.dtype, strict=True) for name, column in defined.items()
    )


def _seal(*, file: Path) -> None:
    # On disk before it has a name, so current never names lost bytes
    with file.open("rb") as reading:
        os.fsync(reading.fileno())
    file.chmod(READ_ONLY)


def _remove(*, folder: Path) -> None:
    # A sealed folder must be opened again before what is in it can be removed
    folder.chmod(PRIVATE_FOLDER)
    shutil.rmtree(folder)

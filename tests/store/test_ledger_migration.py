import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import ProofKind
from fryer.core.ids import RunId
from fryer.store import ledger as ledger_module
from fryer.store.ledger import DATABASE, Ledger, LedgerError
from fryer.store.ledger_export import (
    SCHEMA_VERSION,
    ProbeOutcome,
    ProbeRow,
    StepAction,
    StepOutcome,
    StepRow,
    Table,
)

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

RUN = RunId("20261011T020000Z-4f2a")
START = datetime(2026, 10, 11, 2, 0, tzinfo=UTC)
# The steps table as the code before step 7.8b made it, at version 0, with
# none of the columns a migration has added since
STEPS_AT_0 = (
    'CREATE TABLE "steps" ("run" TEXT NOT NULL, "action" TEXT NOT NULL,'
    ' "asset" TEXT, "key" TEXT, "started_at" INTEGER NOT NULL,'
    ' "ended_at" INTEGER, "bytes_written" INTEGER NOT NULL,'
    ' "spend_gbp" REAL NOT NULL, "outcome" TEXT NOT NULL, "error" TEXT) STRICT'
)


def _database(*, folder: Path) -> Path:
    return folder / DATABASE


def _schema(*, folder: Path) -> tuple[list[tuple[str, str]], int]:
    with closing(sqlite3.connect(_database(folder=folder))) as connection:
        tables = connection.execute(
            "SELECT name, sql FROM sqlite_schema ORDER BY name"
        ).fetchall()
        (version,) = connection.execute("PRAGMA user_version").fetchone()
    return tables, version


def _made_at_version_1(*, folder: Path) -> Ledger:
    # A ledger as the code of step 7.8b left it, before it kept probes
    ledger = Ledger(folder=folder)
    ledger.record(rows=[])
    with closing(sqlite3.connect(_database(folder=folder))) as connection:
        connection.execute(f'DROP TABLE "{Table.PROBES}"')
        connection.execute("PRAGMA user_version = 1")
        connection.commit()
    return ledger


def _made_at_version_0(*, folder: Path) -> Ledger:
    # A ledger as older code left it, holding a promote step it recorded
    ledger = _made_at_version_1(folder=folder)
    with closing(sqlite3.connect(_database(folder=folder))) as connection:
        connection.execute(f'DROP TABLE "{Table.STEPS}"')
        connection.execute(STEPS_AT_0)
        connection.execute(
            f'INSERT INTO "{Table.STEPS}" VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',  # noqa: S608 - the test's own names
            (RUN, "promote", "example.sales", None, 0, 0, 0, 0.0, "succeeded", None),
        )
        connection.execute("PRAGMA user_version = 0")
        connection.commit()
    return ledger


def _promote(*, kind: ProofKind | None, keys: int | None) -> StepRow:
    return StepRow(
        run=RUN,
        action=StepAction.PROMOTE,
        asset="example.sales",
        key=None,
        started_at=START,
        ended_at=START,
        bytes_written=0,
        spend_gbp=0.0,
        outcome=StepOutcome.SUCCEEDED,
        error=None,
        proof_kind=kind,
        proof_keys=keys,
    )


def test_a_new_ledger_is_made_at_the_newest_version(tmp_path: Path) -> None:
    Ledger(folder=tmp_path / "ledger").record(rows=[])

    _, version = _schema(folder=tmp_path / "ledger")
    assert version == SCHEMA_VERSION


@pytest.mark.parametrize(
    "made", [_made_at_version_0, _made_at_version_1], ids=["version 0", "version 1"]
)
def test_an_older_ledger_is_migrated_to_one_as_made_new(
    tmp_path: Path, made: Callable[..., Ledger]
) -> None:
    ledger = made(folder=tmp_path / "old")
    Ledger(folder=tmp_path / "new").record(rows=[])

    ledger.record(rows=[_promote(kind=ProofKind.KEYS, keys=3)])

    assert _schema(folder=tmp_path / "old") == _schema(folder=tmp_path / "new")


def test_a_ledger_made_before_it_kept_probes_records_them(tmp_path: Path) -> None:
    ledger = _made_at_version_1(folder=tmp_path / "ledger")
    probe = ProbeRow(
        run=RUN,
        asset="raw.example.sales",
        key="2024",
        probed_at=START,
        outcome=ProbeOutcome.UNCHANGED,
        url="https://files.example.test/sales-2024.csv",
        etag='"v1"',
        last_modified=None,
        size=2_048,
        reason=None,
    )

    ledger.record(rows=[probe])

    assert ledger.read(row_type=ProbeRow) == (probe,)


def test_a_step_recorded_before_the_migration_reads_with_no_proof_level(
    tmp_path: Path,
) -> None:
    ledger = _made_at_version_0(folder=tmp_path / "ledger")
    decided = _promote(kind=ProofKind.KEYS, keys=3)

    ledger.record(rows=[decided])

    older, newer = ledger.read(row_type=StepRow)
    assert (older.proof(), older.started_at) == (None, datetime(1970, 1, 1, tzinfo=UTC))
    assert newer == decided


def test_a_migration_is_kept_whole_or_not_at_all(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ledger = _made_at_version_0(folder=tmp_path / "ledger")
    before = _schema(folder=tmp_path / "ledger")

    def interrupted(**_: object) -> None:
        msg = "disk I/O error"
        raise sqlite3.OperationalError(msg)

    monkeypatch.setattr(ledger_module, "_set_version", interrupted)
    with pytest.raises(sqlite3.OperationalError):
        ledger.read(row_type=StepRow)

    assert _schema(folder=tmp_path / "ledger") == before


def test_a_ledger_made_by_newer_code_is_refused(tmp_path: Path) -> None:
    ledger = Ledger(folder=tmp_path / "ledger")
    ledger.record(rows=[])
    with closing(sqlite3.connect(_database(folder=tmp_path / "ledger"))) as connection:
        connection.execute(f"PRAGMA user_version = {SCHEMA_VERSION + 1}")
        connection.commit()

    with pytest.raises(LedgerError) as raised:
        ledger.read(row_type=StepRow)

    assert f"made by newer code than this, which writes up to {SCHEMA_VERSION}" in (
        str(raised.value)
    )


def test_a_ledger_whose_tables_are_not_of_its_version_is_refused(
    tmp_path: Path,
) -> None:
    # Today's tables, but said to be older, so migrating would add columns twice
    ledger = Ledger(folder=tmp_path / "ledger")
    ledger.record(rows=[])
    with closing(sqlite3.connect(_database(folder=tmp_path / "ledger"))) as connection:
        connection.execute("PRAGMA user_version = 0")
        connection.commit()

    with pytest.raises(LedgerError) as raised:
        ledger.read(row_type=StepRow)

    assert "table steps is not as this code defines it at version 0" in (
        str(raised.value)
    )


def test_a_ledger_said_to_be_older_than_its_tables_is_refused(tmp_path: Path) -> None:
    # Today's tables, said to be from before the ledger kept probes, so
    # migrating would make the table twice
    ledger = Ledger(folder=tmp_path / "ledger")
    ledger.record(rows=[])
    with closing(sqlite3.connect(_database(folder=tmp_path / "ledger"))) as connection:
        connection.execute("PRAGMA user_version = 1")
        connection.commit()

    with pytest.raises(LedgerError) as raised:
        ledger.read(row_type=StepRow)

    assert "unexpected table probes" in str(raised.value)

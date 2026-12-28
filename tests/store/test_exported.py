from typing import TYPE_CHECKING

import pytest

from fryer.store.exported import NOTHING, exported
from fryer.store.ledger import Ledger
from fryer.store.ledger_export import EXPORTS, LedgerExportError, Table
from tests.store.sample_export import SECOND, sample_rows

if TYPE_CHECKING:
    from pathlib import Path


def test_a_reader_gets_the_rows_of_the_newest_export_in_recorded_order(
    tmp_path: Path,
) -> None:
    rows = sample_rows()
    ledger = Ledger(folder=tmp_path / "ledger")
    ledger.record(rows=[row for table in rows.values() for row in table])
    ledger.export(root=tmp_path / "open", run=SECOND)

    read = exported(root=tmp_path / "open")

    assert list(read.runs) == rows[Table.RUNS]
    assert list(read.steps) == rows[Table.STEPS]
    assert list(read.versions) == rows[Table.VERSIONS]
    assert list(read.inputs) == rows[Table.INPUTS]
    assert list(read.fetches) == rows[Table.FETCHES]
    assert list(read.snapshot_entries) == rows[Table.SNAPSHOT_ENTRIES]
    assert list(read.checks) == rows[Table.CHECKS]


def test_a_tree_with_no_export_has_nothing_to_read(tmp_path: Path) -> None:
    assert exported(root=tmp_path / "open") == NOTHING
    assert not (tmp_path / "open").exists()


def test_an_export_current_names_but_that_is_gone_is_refused(tmp_path: Path) -> None:
    exports = tmp_path / "open" / EXPORTS
    exports.mkdir(parents=True)
    (exports / "current").symlink_to("gone")

    with pytest.raises(LedgerExportError) as raised:
        exported(root=tmp_path / "open")

    assert "is not a ledger export" in str(raised.value)

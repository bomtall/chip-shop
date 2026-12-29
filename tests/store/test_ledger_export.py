from datetime import UTC, datetime
from typing import TYPE_CHECKING

import polars as pl
import pytest
from polars.testing import assert_frame_equal
from pydantic import ValidationError

from fryer.core.declaration import ProofKind
from fryer.core.ids import RunId
from fryer.store.ledger_export import (
    LedgerExportError,
    ProbeOutcome,
    ProbeRow,
    Row,
    RunOutcome,
    RunRow,
    StepAction,
    StepOutcome,
    StepRow,
    Table,
    WaiverRow,
    scan_export,
    to_frame,
    write_export,
)
from fryer.validate.validator import ValidatorName
from tests.store.sample_export import FIRST, IMAGE, sample_tables, written_before

START = datetime(2026, 11, 1, 2, 0, tzinfo=UTC)

if TYPE_CHECKING:
    from pathlib import Path


def _refusal(*, path: Path, tables: dict[Table, pl.DataFrame]) -> str:
    with pytest.raises(LedgerExportError) as raised:
        write_export(path=path, tables=tables)
    return str(raised.value)


def _read_refusal(*, path: Path) -> str:
    with pytest.raises(LedgerExportError) as raised:
        scan_export(path=path)
    return str(raised.value)


def _run(*, started_at: datetime, outcome: str) -> RunRow:
    return RunRow.model_validate(
        {
            "run": FIRST,
            "started_at": started_at,
            "ended_at": None,
            "git_sha": "0" * 40,
            "git_dirty": False,
            "image_digest": IMAGE,
            "outcome": outcome,
        }
    )


def test_the_sample_loads_and_matches_the_schema(tmp_path: Path) -> None:
    sample = sample_tables()

    write_export(path=tmp_path / "export", tables=sample)
    frames = scan_export(path=tmp_path / "export")

    assert list(frames) == list(Table)
    for table, frame in frames.items():
        assert_frame_equal(frame.collect(), sample[table])


def test_an_empty_table_keeps_its_schema(tmp_path: Path) -> None:
    sample = sample_tables()
    empty = to_frame(row_type=WaiverRow, rows=[])

    write_export(path=tmp_path / "export", tables={**sample, Table.WAIVERS: empty})

    waivers = scan_export(path=tmp_path / "export")[Table.WAIVERS].collect()
    assert_frame_equal(waivers, empty)
    assert waivers.columns == list(WaiverRow.model_fields)


def test_columns_are_written_in_the_order_of_the_row(tmp_path: Path) -> None:
    sample = sample_tables()
    runs = sample[Table.RUNS]

    write_export(
        path=tmp_path / "export",
        tables={**sample, Table.RUNS: runs.select(list(reversed(runs.columns)))},
    )

    frames = scan_export(path=tmp_path / "export")
    assert frames[Table.RUNS].collect_schema().names() == list(RunRow.model_fields)


def test_a_row_names_every_column() -> None:
    with pytest.raises(ValidationError) as raised:
        RunRow.model_validate({"run": FIRST})

    assert "git_sha\n  Field required" in str(raised.value)


def test_a_row_refuses_an_unknown_column() -> None:
    with pytest.raises(ValidationError) as raised:
        RunRow.model_validate(
            {**_run(started_at=START, outcome="held").model_dump(), "extra": 1}
        )

    assert "Extra inputs are not permitted" in str(raised.value)


def test_a_row_refuses_a_value_outside_its_list() -> None:
    with pytest.raises(ValidationError) as raised:
        _run(started_at=START, outcome="unknown")

    assert "'succeeded', 'held', 'failed' or 'interrupted'" in str(raised.value)


def test_a_row_refuses_a_time_without_a_zone() -> None:
    with pytest.raises(ValidationError) as raised:
        _run(started_at=START.replace(tzinfo=None), outcome="held")

    assert "timezone" in str(raised.value)


@pytest.mark.parametrize(
    ("asset", "key", "expected"),
    [
        ("not a name", "2024", "is not a name"),
        ("example.sales", "", "at least 1 character"),
    ],
    ids=["asset", "empty key"],
)
def test_a_row_refuses_a_bad_asset_or_key(asset: str, key: str, expected: str) -> None:
    with pytest.raises(ValidationError) as raised:
        WaiverRow.model_validate(
            {
                "run": RunId("run"),
                "asset": asset,
                "key": key,
                "content_hash": "0" * 64,
                "validator": ValidatorName.ROW_COUNT_BOUNDS,
                "column_name": None,
                "measured": "1",
                "reason": "a reason",
            }
        )

    assert expected in str(raised.value)


def test_a_table_holds_only_its_own_rows() -> None:
    # Typed as the base class, as rows gathered from several tables would be
    rows: list[Row] = [_run(started_at=START, outcome="held")]

    with pytest.raises(LedgerExportError) as raised:
        to_frame(row_type=WaiverRow, rows=rows)

    assert "a WaiverRow table cannot hold RunRow" in str(raised.value)


def test_a_field_with_no_column_type_is_refused() -> None:
    class Listed(Row):
        tags: list[str]

    with pytest.raises(TypeError) as raised:
        to_frame(row_type=Listed, rows=[])

    assert "has no column type" in str(raised.value)


def test_a_missing_table_is_refused(tmp_path: Path) -> None:
    tables = sample_tables()
    del tables[Table.WAIVERS]

    assert "no table waivers" in _refusal(path=tmp_path / "export", tables=tables)


def test_a_missing_column_is_refused(tmp_path: Path) -> None:
    tables = sample_tables()
    tables[Table.RUNS] = tables[Table.RUNS].drop("git_sha")

    assert "runs has no column git_sha" in _refusal(
        path=tmp_path / "export", tables=tables
    )


def test_an_unexpected_column_is_refused(tmp_path: Path) -> None:
    tables = sample_tables()
    tables[Table.RUNS] = tables[Table.RUNS].with_columns(extra=pl.lit(1))

    assert "runs has an unexpected column extra" in _refusal(
        path=tmp_path / "export", tables=tables
    )


def test_a_wrong_type_is_refused(tmp_path: Path) -> None:
    tables = sample_tables()
    tables[Table.FETCHES] = tables[Table.FETCHES].cast({"bytes": pl.Int32})

    assert "fetches.bytes is Int32, not Int64" in _refusal(
        path=tmp_path / "export", tables=tables
    )


def test_free_text_in_a_fixed_list_is_refused(tmp_path: Path) -> None:
    tables = sample_tables()
    tables[Table.RUNS] = tables[Table.RUNS].cast({"outcome": pl.String})

    assert "runs.outcome is String, not Enum" in _refusal(
        path=tmp_path / "export", tables=tables
    )


def test_a_frame_cannot_hold_a_value_outside_a_fixed_list() -> None:
    with pytest.raises(pl.exceptions.InvalidOperationError):
        pl.Series(["unknown"], dtype=pl.Enum(RunOutcome))


def test_a_null_where_none_is_allowed_is_refused(tmp_path: Path) -> None:
    tables = sample_tables()
    tables[Table.VERSIONS] = tables[Table.VERSIONS].with_columns(
        data_id=pl.lit(None, dtype=pl.String)
    )

    assert "versions.data_id holds 2 nulls, but may hold none" in _refusal(
        path=tmp_path / "export", tables=tables
    )


def test_a_refused_export_writes_nothing(tmp_path: Path) -> None:
    tables = sample_tables()
    del tables[Table.WAIVERS]

    _refusal(path=tmp_path / "export", tables=tables)

    assert not (tmp_path / "export").exists()


def test_an_export_is_never_written_over(tmp_path: Path) -> None:
    write_export(path=tmp_path / "export", tables=sample_tables())

    assert "already exists" in _refusal(
        path=tmp_path / "export", tables=sample_tables()
    )


def test_reading_refuses_a_missing_table(tmp_path: Path) -> None:
    write_export(path=tmp_path / "export", tables=sample_tables())
    (tmp_path / "export" / "waivers.parquet").unlink()

    assert "no table waivers" in _read_refusal(path=tmp_path / "export")


def test_reading_refuses_an_unexpected_table(tmp_path: Path) -> None:
    write_export(path=tmp_path / "export", tables=sample_tables())
    pl.DataFrame({"a": [1]}).write_parquet(tmp_path / "export" / "extra.parquet")

    assert "unexpected table extra" in _read_refusal(path=tmp_path / "export")


def test_reading_refuses_a_changed_column(tmp_path: Path) -> None:
    sample = sample_tables()
    write_export(path=tmp_path / "export", tables=sample)
    runs = sample[Table.RUNS].drop("git_sha")
    runs.write_parquet(tmp_path / "export" / "runs.parquet")

    assert "runs has no column git_sha" in _read_refusal(path=tmp_path / "export")


def test_an_export_written_before_a_list_grew_reads_as_today(tmp_path: Path) -> None:
    sample = sample_tables()
    write_export(path=tmp_path / "export", tables=sample)
    written_before(path=tmp_path / "export")
    checks = pl.read_parquet(tmp_path / "export" / "checks.parquet")
    assert checks.schema["validator"] == pl.Enum([ValidatorName.ROW_COUNT_BOUNDS.value])

    frames = scan_export(path=tmp_path / "export")

    for table, frame in frames.items():
        assert_frame_equal(frame.collect(), sample[table])


def test_reading_refuses_a_list_value_this_code_does_not_know(tmp_path: Path) -> None:
    sample = sample_tables()
    write_export(path=tmp_path / "export", tables=sample)
    written_before(path=tmp_path / "export")
    # Named by the list, though no row holds it, as a removed validator would be
    known = [ValidatorName.ROW_COUNT_BOUNDS.value, "retired_validator"]
    sample[Table.CHECKS].cast({"validator": pl.Enum(known)}).write_parquet(
        tmp_path / "export" / "checks.parquet"
    )

    assert "checks.validator is Enum(categories=['row_count_bounds'," in (
        _read_refusal(path=tmp_path / "export")
    )


def test_reading_refuses_free_text_in_a_fixed_list(tmp_path: Path) -> None:
    sample = sample_tables()
    write_export(path=tmp_path / "export", tables=sample)
    runs = sample[Table.RUNS].cast({"outcome": pl.String})
    runs.write_parquet(tmp_path / "export" / "runs.parquet")

    assert "runs.outcome is String, not Enum" in _read_refusal(path=tmp_path / "export")


def _rewritten_steps(*, path: Path, steps: pl.DataFrame) -> None:
    # An export is made read-only, so it is opened up to be written over
    path.chmod(0o700)
    (path / "steps.parquet").chmod(0o600)
    steps.write_parquet(path / "steps.parquet")


def _without_probes(*, path: Path) -> dict[Table, pl.DataFrame]:
    # As the code before step 8.7b wrote it, with no probes table, which then
    # reads empty; what the sample is to read as
    path.chmod(0o700)
    (path / "probes.parquet").unlink()
    sample = sample_tables()
    return {**sample, Table.PROBES: sample[Table.PROBES].clear()}


def test_an_export_written_before_a_migration_reads_as_today(tmp_path: Path) -> None:
    # As the code before step 7.8b wrote it, with no proof level on its steps
    sample = sample_tables()
    write_export(path=tmp_path / "export", tables=sample)
    _rewritten_steps(
        path=tmp_path / "export",
        steps=sample[Table.STEPS].drop("proof_kind", "proof_keys"),
    )
    expected = _without_probes(path=tmp_path / "export")

    frames = scan_export(path=tmp_path / "export")

    for table, frame in frames.items():
        assert_frame_equal(frame.collect(), expected[table])


def test_an_export_written_before_a_table_was_added_reads_as_today(
    tmp_path: Path,
) -> None:
    write_export(path=tmp_path / "export", tables=sample_tables())
    expected = _without_probes(path=tmp_path / "export")

    frames = scan_export(path=tmp_path / "export")

    assert list(frames) == list(Table)
    for table, frame in frames.items():
        assert_frame_equal(frame.collect(), expected[table])


def test_an_export_with_a_table_its_version_lacks_is_refused(tmp_path: Path) -> None:
    # Probes beside steps with no proof level: no version had both
    sample = sample_tables()
    write_export(path=tmp_path / "export", tables=sample)
    _rewritten_steps(
        path=tmp_path / "export",
        steps=sample[Table.STEPS].drop("proof_kind", "proof_keys"),
    )

    assert "steps has no column proof_kind" in _read_refusal(path=tmp_path / "export")


def test_an_export_of_no_version_of_the_schema_is_refused(tmp_path: Path) -> None:
    # Half of a migration's columns is neither the schema before it nor after
    sample = sample_tables()
    write_export(path=tmp_path / "export", tables=sample)
    _rewritten_steps(
        path=tmp_path / "export", steps=sample[Table.STEPS].drop("proof_keys")
    )

    assert "steps has no column proof_keys" in _read_refusal(path=tmp_path / "export")


def _step(*, action: StepAction, kind: ProofKind | None, keys: int | None) -> StepRow:
    return StepRow(
        run=FIRST,
        action=action,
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


@pytest.mark.parametrize(
    ("kind", "keys", "named"),
    [
        (ProofKind.FULL, None, "full"),
        (ProofKind.KEYS, 3, "keys:3"),
        (ProofKind.EXAMPLES, None, "examples"),
        (None, None, None),
    ],
    ids=["full", "keys", "examples", "none"],
)
def test_a_promote_step_gives_the_proof_level_it_records(
    kind: ProofKind | None, keys: int | None, named: str | None
) -> None:
    level = _step(action=StepAction.PROMOTE, kind=kind, keys=keys).proof()

    assert (None if level is None else level.named()) == named


@pytest.mark.parametrize(
    ("action", "kind", "keys", "expected"),
    [
        (StepAction.BUILD, ProofKind.FULL, None, "a build step decides no promotion"),
        (StepAction.PROMOTE, ProofKind.KEYS, None, "counts keys when it is keys:N"),
        (StepAction.PROMOTE, ProofKind.FULL, 3, "counts keys when it is keys:N"),
        (StepAction.PROMOTE, None, 3, "counts keys when it is keys:N"),
        (StepAction.PROMOTE, ProofKind.KEYS, 0, "at least one key, not 0"),
        (StepAction.PROMOTE, ProofKind.KEYS, -1, "at least one key, not -1"),
    ],
    ids=[
        "not a promote step",
        "keys uncounted",
        "full counted",
        "count alone",
        "no keys",
        "negative keys",
    ],
)
def test_a_step_refuses_a_proof_level_it_cannot_hold(
    action: StepAction, kind: ProofKind | None, keys: int | None, expected: str
) -> None:
    with pytest.raises(ValidationError) as raised:
        _step(action=action, kind=kind, keys=keys)

    assert expected in str(raised.value)


def _probe(**changed: object) -> ProbeRow:
    said = {
        "run": FIRST,
        "asset": "raw.example.sales",
        "key": "2024",
        "probed_at": START,
        "outcome": ProbeOutcome.UNCHANGED,
        "url": "https://files.example.test/sales-2024.csv",
        "etag": '"v1"',
        "last_modified": None,
        "size": None,
        "reason": None,
    }
    return ProbeRow.model_validate({**said, **changed})


@pytest.mark.parametrize(
    ("changed", "expected"),
    [
        ({"reason": "its ETag changed"}, "a reason when, and only when"),
        ({"outcome": ProbeOutcome.STALE}, "a reason when, and only when"),
        (
            {"outcome": ProbeOutcome.FAILED, "reason": "answered 503"},
            "could not be asked said nothing of the file",
        ),
        (
            {"outcome": ProbeOutcome.STALE, "reason": "moved", "url": None},
            "a stale probe asked for the file at a url",
        ),
    ],
    ids=["unchanged with a reason", "stale without", "failed but said", "no url"],
)
def test_a_probe_refuses_what_it_cannot_have_seen(
    changed: dict[str, object], expected: str
) -> None:
    with pytest.raises(ValidationError) as raised:
        _probe(**changed)

    assert expected in str(raised.value)

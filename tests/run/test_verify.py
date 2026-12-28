import secrets
from contextlib import contextmanager
from dataclasses import replace
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.cli.main import ExitStatus
from fryer.cli.tables import SHORT_HASH
from fryer.core.graph import load_graph
from fryer.run import build as build_module
from fryer.run import verify as verify_module
from fryer.run.output import (
    Built,
    Differed,
    LogicPart,
    Reproduced,
    RunOutput,
    Unbuilt,
    VerifyOutput,
)
from fryer.run.verify import VerifyError, verify
from fryer.store.disk import DiskStore
from fryer.store.exported import exported
from fryer.store.files import READ_ONLY
from fryer.store.interface import StoreError
from fryer.store.lookup import ACCESS_CLASS
from tests.cli.fixture import (
    CODE,
    FIXTURES,
    RAW,
    SALES,
    fixture_machine,
    in_space,
    said,
    served_fixture,
)
from tests.fetch.local import sleeper

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

    from fryer.cli.machine import Machine

SALES_KEYS = {"2013", "2024"}


def _machine(*, tmp_path: Path) -> Machine:
    return fixture_machine(
        folder=tmp_path,
        environ=in_space(folder=tmp_path),
        sleep=sleeper(),
        routes=served_fixture(),
    )


def _ran(*, machine: Machine) -> RunOutput:
    done = said(argv=["run", "--json"], machine=machine)
    assert done.status == ExitStatus.SUCCEEDED, done.err
    return RunOutput.model_validate_json(done.out)


def _verified(*, machine: Machine, run: str, status: ExitStatus) -> VerifyOutput:
    done = said(argv=["verify", run, "--json"], machine=machine)
    assert done.status == status, done.err
    return VerifyOutput.model_validate_json(done.out)


def _space(*, tmp_path: Path) -> Path:
    return tmp_path / "space" / ACCESS_CLASS


def _held(*, tmp_path: Path) -> set[str]:
    # Every file the space holds, so a verify can be seen to add none
    space = _space(tmp_path=tmp_path)
    return {str(path.relative_to(space)) for path in space.rglob("*")}


def _raw_path(*, tmp_path: Path, run: RunOutput, key: str) -> Path:
    return _space(tmp_path=tmp_path) / "raw" / _built(run=run)[RAW, key]


def _built(*, run: RunOutput) -> dict[tuple[str, str], str]:
    return {
        (each.asset, each.key): each.content_hash
        for each in run.results
        if isinstance(each, Built)
    }


def test_a_past_run_is_rebuilt_and_matches_and_readers_see_no_change(
    tmp_path: Path,
) -> None:
    machine = _machine(tmp_path=tmp_path)
    run = _ran(machine=machine)
    held = _held(tmp_path=tmp_path)

    output = _verified(machine=machine, run=run.run.run, status=ExitStatus.SUCCEEDED)

    assert output.run == run.run
    assert output.reproduced()
    assert {each.key for each in output.keys} == SALES_KEYS
    assert all(each.changed == () for each in output.keys)
    assert {(each.asset, each.key): each.recorded for each in output.keys} == {
        ref: content for ref, content in _built(run=run).items() if ref[0] == SALES
    }
    # Nothing written to the space: no object, no manifest, no ledger export
    assert _held(tmp_path=tmp_path) == held


def test_a_tampered_raw_file_is_reported_as_a_mismatch(tmp_path: Path) -> None:
    machine = _machine(tmp_path=tmp_path)
    run = _ran(machine=machine)
    raw = _raw_path(tmp_path=tmp_path, run=run, key="2024")
    raw.chmod(0o640)
    # One sale dropped from the bytes the run read, as a disk fault might
    raw.write_bytes(
        b"".join(FIXTURES["2024"].read_bytes().splitlines(keepends=True)[1:])
    )
    raw.chmod(READ_ONLY)

    output = _verified(machine=machine, run=run.run.run, status=ExitStatus.DIFFERED)

    outcomes = {each.key: each.outcome for each in output.keys}
    assert outcomes == {"2013": Reproduced.MATCHED, "2024": Reproduced.DIFFERED}
    [differed] = [each for each in output.keys if isinstance(each, Differed)]
    assert differed.rebuilt != differed.recorded
    assert differed.changed == ()


def test_a_nondeterministic_build_is_reported_as_a_mismatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    machine = _machine(tmp_path=tmp_path)
    run = _ran(machine=machine)
    configured = build_module.configured

    @contextmanager
    def random(**kwargs: object) -> Generator[pl.LazyFrame]:
        # A build that reads something other than its inputs, as a clock would
        with configured(**kwargs) as frame:  # ty: ignore[invalid-argument-type]
            yield frame.with_columns(drawn=pl.lit(secrets.token_hex(8)))

    monkeypatch.setattr(build_module, "configured", random)

    output = _verified(machine=machine, run=run.run.run, status=ExitStatus.DIFFERED)

    assert {each.outcome for each in output.keys} == {Reproduced.DIFFERED}
    text = said(argv=["verify", run.run.run], machine=machine).out
    assert "differed" in text
    assert "by the same logic" in text
    assert "0 of 2 keys rebuilt to the content recorded" in text
    changed = CODE.model_copy(update={"environment_hash": "f" * 64})
    later = said(
        argv=["verify", run.run.run], machine=replace(machine, code=lambda: changed)
    )
    assert "perhaps as expected, as its logic changed since" in later.out


def test_raw_no_longer_in_the_store_refuses_before_anything_is_built(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    machine = _machine(tmp_path=tmp_path)
    run = _ran(machine=machine)
    raw = _raw_path(tmp_path=tmp_path, run=run, key="2013")
    raw.unlink()

    def _refuse(**_: object) -> None:
        raise AssertionError

    monkeypatch.setattr(verify_module, "build_key", _refuse)
    done = said(argv=["verify", run.run.run], machine=machine)

    assert done.status == ExitStatus.REFUSED
    assert "is no longer in the store" in done.err
    assert f"{RAW} 2013 ({raw.name})" in done.err
    assert done.out == ""


def test_a_run_not_in_the_ledger_export_is_refused(tmp_path: Path) -> None:
    machine = _machine(tmp_path=tmp_path)
    _ran(machine=machine)

    done = said(argv=["verify", "20990101T000000Z-ffff"], machine=machine)

    assert done.status == ExitStatus.REFUSED
    assert "no run 20990101T000000Z-ffff" in done.err


def test_inputs_that_do_not_hash_to_the_data_id_are_refused(tmp_path: Path) -> None:
    machine = _machine(tmp_path=tmp_path)
    run = _ran(machine=machine)
    space = tmp_path / "space"
    known = exported(root=space / ACCESS_CLASS)

    with pytest.raises(VerifyError) as raised:
        verify(
            run=run.run.run,
            exported=known.model_copy(update={"inputs": known.inputs[1:]}),
            store=DiskStore(location=space),
            graph=load_graph(directory=machine.datasets),
            code=CODE,
            scratch=tmp_path,
            verified_at=run.run.started_at,
        )

    assert "are not those its data id was worked out from" in str(raised.value)


def test_a_changed_environment_is_said_and_the_keys_still_match(
    tmp_path: Path,
) -> None:
    machine = _machine(tmp_path=tmp_path)
    run = _ran(machine=machine)
    now = CODE.model_copy(
        update={
            "environment_hash": "f" * 64,
            "git_sha": "1" * 40,
            "git_dirty": True,
            "image_digest": "sha256:" + "2" * 64,
        }
    )
    later = replace(machine, code=lambda: now)

    output = _verified(machine=later, run=run.run.run, status=ExitStatus.SUCCEEDED)
    text = said(argv=["verify", run.run.run], machine=later).out

    assert all(each.changed == (LogicPart.ENVIRONMENT,) for each in output.keys)
    assert output.head == now.git_sha
    assert "rebuilt by 111111111111, with uncommitted changes" in text
    assert "another image, whose system libraries may build other content" in text
    assert "matched  environment" in text
    assert "2 of 2 keys rebuilt to the content recorded" in text


def test_a_run_built_from_uncommitted_code_is_said(tmp_path: Path) -> None:
    machine = _machine(tmp_path=tmp_path)
    dirty = CODE.model_copy(update={"git_dirty": True})
    run = _ran(machine=replace(machine, code=lambda: dirty))

    text = said(argv=["verify", run.run.run], machine=machine).out

    built = "built by " + CODE.git_sha[:SHORT_HASH] + ", with uncommitted changes,"
    assert built in text
    assert "rebuilt by " + CODE.git_sha[:SHORT_HASH] + ", image" in text


def test_a_build_that_fails_now_is_reported_unbuilt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    machine = _machine(tmp_path=tmp_path)
    run = _ran(machine=machine)

    def _fails(**_: object) -> None:
        msg = "the source does not read as declared"
        raise StoreError(msg)

    monkeypatch.setattr(verify_module, "build_key", _fails)
    output = _verified(machine=machine, run=run.run.run, status=ExitStatus.DIFFERED)
    text = said(argv=["verify", run.run.run], machine=machine).out

    assert all(isinstance(each, Unbuilt) for each in output.keys)
    assert "unbuilt" in text
    assert "the source does not read as declared" in text


def test_an_asset_no_longer_declared_is_reported_unbuilt(tmp_path: Path) -> None:
    machine = _machine(tmp_path=tmp_path)
    run = _ran(machine=machine)
    (machine.datasets / f"{SALES}.toml").unlink()

    output = _verified(machine=machine, run=run.run.run, status=ExitStatus.DIFFERED)

    assert {each.key for each in output.keys} == SALES_KEYS
    assert all(
        isinstance(each, Unbuilt) and each.error == f"{SALES} is no longer declared"
        for each in output.keys
    )


def test_a_run_that_built_nothing_verifies_with_nothing_to_rebuild(
    tmp_path: Path,
) -> None:
    machine = _machine(tmp_path=tmp_path)
    _ran(machine=machine)
    second = _ran(machine=machine)

    done = said(argv=["verify", second.run.run], machine=machine)

    assert done.status == ExitStatus.SUCCEEDED
    assert done.out.endswith(
        "built by 000000000000, image none; rebuilt by 000000000000, image none\n"
        "nothing built\n"
    )


def test_a_matched_key_shows_its_content(tmp_path: Path) -> None:
    machine = _machine(tmp_path=tmp_path)
    run = _ran(machine=machine)

    text = said(argv=["verify", run.run.run], machine=machine).out

    rows = [line.split() for line in text.splitlines()]
    for (asset, key), content in _built(run=run).items():
        if asset == SALES:
            assert [SALES, key, "matched", content[:12]] in rows


def test_each_rebuild_is_removed_from_the_scratch_folder_once_hashed(
    tmp_path: Path,
) -> None:
    machine = _machine(tmp_path=tmp_path)
    run = _ran(machine=machine)
    space = tmp_path / "space"
    scratch = tmp_path / "scratch"
    scratch.mkdir()

    output = verify(
        run=run.run.run,
        exported=exported(root=space / ACCESS_CLASS),
        store=DiskStore(location=space),
        graph=load_graph(directory=machine.datasets),
        code=CODE,
        scratch=scratch,
        verified_at=run.run.started_at,
    )

    assert output.reproduced()
    assert list(scratch.iterdir()) == []

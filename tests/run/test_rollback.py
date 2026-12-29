from dataclasses import replace
from datetime import timedelta
from typing import TYPE_CHECKING

import pytest

from fryer.core.ids import RunId
from fryer.core.keys import expected_keys
from fryer.core.settings import Env, Settings
from fryer.run.code import code_hashes
from fryer.run.planner import Holdings, plan
from fryer.run.rollback import RollbackError, rollback
from fryer.store.ledger import Ledger
from fryer.store.ledger_export import (
    RunOutcome,
    RunRow,
    SnapshotEntryRow,
    StepAction,
    StepOutcome,
    StepRow,
    VersionRow,
    VersionStatus,
)
from fryer.store.lookup import ACCESS_CLASS
from tests.fetch.local import sleeper
from tests.run.headroom import HEADROOM
from tests.run.test_runner import (
    CODE,
    FIXTURES,
    GOLDEN,
    RAW,
    SALES,
    _built,
    _fixture_routes,
    _graph,
    _ledger,
    _manifests,
    _run,
    _settings,
    _store,
    _watch_plans,
    _with_2024,
)
from tests.run.test_runner_promotion import DECLARED, _night, _promoting, _rebuilt

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.graph import Graph
    from fryer.core.ids import ContentHash
    from fryer.run.output import RollbackOutput, RunOutput
    from tests.fetch.local import Sleeper

# Revised at the source to another size, so a probe finds it changed
REVISED = (
    FIXTURES["2024"].read_bytes().replace(b'"NEWBUILD CLOSE"', b'"NEWBUILD CLOSE EAST"')
)
REJECTED = "its data id was rejected by a rollback; waiting for a fix"


def _rolled_back(*, tmp_path: Path, sleep: Sleeper, to: RunId) -> RollbackOutput:
    sleep.clock.advance(by=timedelta(hours=1))
    return rollback(
        settings=_settings(tmp_path=tmp_path), clock=sleep.clock, code=CODE, to=to
    )


def _night_after(
    *, tmp_path: Path, graph: Graph, sleep: Sleeper, data: bytes
) -> RunOutput:
    sleep.clock.advance(by=timedelta(days=1))
    return _run(
        tmp_path=tmp_path, graph=graph, routes=_with_2024(data=data), sleep=sleep
    )


def _revised(*, tmp_path: Path) -> tuple[Sleeper, Graph, RunOutput, RunOutput]:
    # The fixture published, then 2024 revised at the source and published
    sleep = sleeper()
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    first = _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleep)
    second = _night_after(tmp_path=tmp_path, graph=graph, sleep=sleep, data=REVISED)
    assert _seen(tmp_path=tmp_path)["2024"] != GOLDEN["2024"]
    return sleep, graph, first, second


def _seen(*, tmp_path: Path) -> dict[str, ContentHash]:
    return dict(_store(tmp_path=tmp_path).resolve(asset=SALES))


def _reasons(*, tmp_path: Path, graph: Graph, sleep: Sleeper) -> dict[str, str]:
    # What the planner says of each sales key, judged as the next run would
    expected = expected_keys(graph=graph, clock=sleep.clock, discovered={})
    ledger = _ledger(tmp_path=tmp_path)
    planned = plan(
        planned_at=sleep.clock.now(),
        expected=expected,
        hashes=code_hashes(graph=graph, code=CODE, assets=expected).tables,
        holdings=Holdings(
            snapshot=dict(_store(tmp_path=tmp_path).snapshot(at=None)),
            versions=ledger.read(row_type=VersionRow),
            steps=ledger.read(row_type=StepRow),
        ),
        unoffered=frozenset(),
        changed={},
    )
    return {each.key: each.reason for each in planned.keys if each.asset == SALES}


def _rejected(*, tmp_path: Path) -> list[tuple[str, ContentHash]]:
    return [
        (version.key, version.content_hash)
        for version in _ledger(tmp_path=tmp_path).read(row_type=VersionRow)
        if version.status == VersionStatus.REJECTED
    ]


def test_a_rollback_returns_readers_to_the_earlier_snapshot_in_one_swap(
    tmp_path: Path,
) -> None:
    sleep, _, first, second = _revised(tmp_path=tmp_path)
    store = _store(tmp_path=tmp_path)
    withdrawn = store.snapshot(at=None)

    rolled = _rolled_back(tmp_path=tmp_path, sleep=sleep, to=first.run.run)

    assert rolled.to == first.run.run
    assert rolled.run.outcome == RunOutcome.SUCCEEDED
    assert store.snapshot(at=None) == store.snapshot(at=first.run.run)
    # Published as the rollback's own snapshot, so readers see it in one swap
    assert _manifests(tmp_path=tmp_path) == [
        f"{run}.json" for run in (first.run.run, second.run.run, rolled.run.run)
    ]
    assert [
        (each.asset, each.key, each.withdrawn, each.restored, each.rejected)
        for each in rolled.withdrawn
    ] == [
        (
            ref.asset,
            ref.key,
            withdrawn[ref],
            store.snapshot(at=first.run.run)[ref],
            ref.asset == SALES,
        )
        for ref in sorted(withdrawn, key=lambda ref: (ref.asset, ref.key))
        if ref.key == "2024"
    ]
    assert _rejected(tmp_path=tmp_path) == [
        ("2024", _built(output=second)[SALES, "2024"])
    ]
    ledger = _ledger(tmp_path=tmp_path)
    entries = ledger.read(row_type=SnapshotEntryRow)
    assert {entry.run for entry in entries} == {
        first.run.run,
        second.run.run,
        rolled.run.run,
    }
    assert [
        step.action
        for step in ledger.read(row_type=StepRow)
        if step.run == rolled.run.run
    ] == [StepAction.ROLLBACK]
    assert ledger.read(row_type=RunRow)[-1] == rolled.run


def test_a_withdrawn_version_is_not_published_again_by_the_next_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sleep, graph, first, second = _revised(tmp_path=tmp_path)
    rolled = _rolled_back(tmp_path=tmp_path, sleep=sleep, to=first.run.run)
    # Readers see 2024 as built from the raw they see again
    assert _reasons(tmp_path=tmp_path, graph=graph, sleep=sleep)["2024"] == (
        "data id matches"
    )
    plans = _watch_plans(monkeypatch=monkeypatch)

    third = _night_after(tmp_path=tmp_path, graph=graph, sleep=sleep, data=REVISED)

    # The source still sends the revision, which is raw, taken up again; built
    # from it, 2024 would be what was withdrawn, so it is not built at all
    assert list(_built(output=third)) == [(RAW, "2024")]
    (plan,) = plans
    assert {
        each.key: each.reason for each in plan.output.keys if each.asset == RAW
    } == {
        "2024": (
            f"withdrawn by rollback {rolled.run.run}, though the source still"
            f" offers what run {second.run.run} fetched, so it is taken up again"
        ),
        "2013": "fetched",
    }
    assert _seen(tmp_path=tmp_path) == GOLDEN
    assert _reasons(tmp_path=tmp_path, graph=graph, sleep=sleep) == {
        "2024": REJECTED,
        "2013": "data id matches",
    }
    fourth = _night_after(tmp_path=tmp_path, graph=graph, sleep=sleep, data=REVISED)
    assert fourth.results == ()


def test_new_data_after_a_rollback_is_built_and_published(tmp_path: Path) -> None:
    sleep, graph, first, second = _revised(tmp_path=tmp_path)
    _rolled_back(tmp_path=tmp_path, sleep=sleep, to=first.run.run)
    fixed = (
        FIXTURES["2024"]
        .read_bytes()
        .replace(b'"NEWBUILD CLOSE"', b'"NEWBUILD CLOSE NORTH"')
    )

    third = _night_after(tmp_path=tmp_path, graph=graph, sleep=sleep, data=fixed)

    # Its data id changed, so the withdrawn version stands in its way no longer
    built = _built(output=third)[SALES, "2024"]
    assert built not in {GOLDEN["2024"], _built(output=second)[SALES, "2024"]}
    assert _seen(tmp_path=tmp_path) == {**GOLDEN, "2024": built}


def test_a_promotion_rolled_back_is_not_promoted_again(tmp_path: Path) -> None:
    sleep, relabelled, rebuilt = _rebuilt(tmp_path=tmp_path)
    first = _ledger(tmp_path=tmp_path).read(row_type=RunRow)[0].run
    night = _night(graph=relabelled, code=CODE, goldens=DECLARED)
    _promoting(tmp_path=tmp_path, sleep=sleep, night=night)
    assert _seen(tmp_path=tmp_path) == {
        key: content for (_, key), content in _built(output=rebuilt).items()
    }

    rolled = _rolled_back(tmp_path=tmp_path, sleep=sleep, to=first)
    again = _promoting(tmp_path=tmp_path, sleep=sleep, night=night)

    # Built again, each key would be what was withdrawn, though the change
    # is still declared: readers keep the old until a fix changes its data id
    assert again.results == ()
    assert _seen(tmp_path=tmp_path) == GOLDEN
    assert _manifests(tmp_path=tmp_path)[-1] == f"{rolled.run.run}.json"
    assert set(_rejected(tmp_path=tmp_path)) == {
        (key, content) for (_, key), content in _built(output=rebuilt).items()
    }
    assert set(_reasons(tmp_path=tmp_path, graph=relabelled, sleep=sleep).values()) == {
        REJECTED
    }


def test_new_data_after_a_promotion_rolled_back_holds_its_asset_and_says_so(
    tmp_path: Path,
) -> None:
    sleep, relabelled, _ = _rebuilt(tmp_path=tmp_path)
    first = _ledger(tmp_path=tmp_path).read(row_type=RunRow)[0].run
    night = _night(graph=relabelled, code=CODE, goldens=DECLARED)
    _promoting(tmp_path=tmp_path, sleep=sleep, night=night)
    _rolled_back(tmp_path=tmp_path, sleep=sleep, to=first)
    fixed = (
        FIXTURES["2024"]
        .read_bytes()
        .replace(b'"NEWBUILD CLOSE"', b'"NEWBUILD CLOSE NORTH"')
    )
    arrived = replace(night, routes=_with_2024(data=fixed))
    built = _promoting(tmp_path=tmp_path, sleep=sleep, night=arrived)
    assert (SALES, "2024") in _built(output=built)

    held = _promoting(tmp_path=tmp_path, sleep=sleep, night=arrived)

    # Built by the logic rolled back, it would sit beside 2013 of the old, whose
    # rebuild was withdrawn: the asset holds, as a run that says so, until a fix
    assert held.run.outcome == RunOutcome.HELD
    assert _seen(tmp_path=tmp_path) == GOLDEN
    (step,) = [
        each
        for each in _ledger(tmp_path=tmp_path).read(row_type=StepRow)
        if each.run == held.run.run and each.action == StepAction.PROMOTE
    ]
    assert step.outcome == StepOutcome.HELD
    assert step.error is not None
    assert "a rollback withdrew what 1 of its keys build to now" in step.error


def test_a_rollback_to_objects_the_store_lost_is_refused_unrecorded(
    tmp_path: Path,
) -> None:
    sleep, _, first, _ = _revised(tmp_path=tmp_path)
    runs = _ledger(tmp_path=tmp_path).read(row_type=RunRow)
    lost = _built(output=first)[SALES, "2024"]
    objects = tmp_path / "space" / ACCESS_CLASS / "objects"
    objects.chmod(0o700)
    (objects / lost).chmod(0o700)
    (objects / lost).rename(tmp_path / "lost")

    with pytest.raises(RollbackError) as refused:
        _rolled_back(tmp_path=tmp_path, sleep=sleep, to=first.run.run)

    assert f"store no longer holds, so readers cannot see them again: {lost}" in str(
        refused.value
    )
    assert _ledger(tmp_path=tmp_path).read(row_type=RunRow) == runs


def test_a_rollback_killed_after_its_swap_is_settled_by_the_next_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sleep, graph, first, second = _revised(tmp_path=tmp_path)

    def killed(*_: object, **__: object) -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patched:
        patched.setattr(Ledger, "record_rolled_back", killed)
        with pytest.raises(KeyboardInterrupt):
            _rolled_back(tmp_path=tmp_path, sleep=sleep, to=first.run.run)
    killed_run = _ledger(tmp_path=tmp_path).read(row_type=RunRow)[-1]
    assert killed_run.outcome == RunOutcome.INTERRUPTED
    assert _seen(tmp_path=tmp_path) == GOLDEN
    assert _rejected(tmp_path=tmp_path) == []
    # Rolled back over, it would be discarded unrecorded, so is refused
    with pytest.raises(RollbackError) as refused:
        _rolled_back(tmp_path=tmp_path, sleep=sleep, to=second.run.run)
    assert f"readers see what run {killed_run.run} published" in str(refused.value)

    third = _night_after(tmp_path=tmp_path, graph=graph, sleep=sleep, data=REVISED)

    # Settled as a rollback, not a run's publish: what it withdrew is rejected
    assert list(_built(output=third)) == [(RAW, "2024")]
    assert _seen(tmp_path=tmp_path) == GOLDEN
    assert _rejected(tmp_path=tmp_path) == [
        ("2024", _built(output=second)[SALES, "2024"])
    ]
    ledger = _ledger(tmp_path=tmp_path)
    assert [
        step.action
        for step in ledger.read(row_type=StepRow)
        if step.run == killed_run.run
    ] == [StepAction.ROLLBACK]
    assert killed_run.run in {
        entry.run for entry in ledger.read(row_type=SnapshotEntryRow)
    }


def test_a_rollback_to_a_snapshot_never_recorded_is_refused(tmp_path: Path) -> None:
    sleep, _, _, _ = _revised(tmp_path=tmp_path)
    before = _manifests(tmp_path=tmp_path)

    with pytest.raises(RollbackError) as refused:
        _rolled_back(tmp_path=tmp_path, sleep=sleep, to=RunId("../elsewhere"))

    assert "run ../elsewhere published no snapshot the ledger records" in str(
        refused.value
    )
    assert _manifests(tmp_path=tmp_path) == before
    assert len(_ledger(tmp_path=tmp_path).read(row_type=RunRow)) == len(before)


def test_a_rollback_to_what_readers_see_is_refused(tmp_path: Path) -> None:
    sleep, _, _, second = _revised(tmp_path=tmp_path)

    with pytest.raises(RollbackError) as refused:
        _rolled_back(tmp_path=tmp_path, sleep=sleep, to=second.run.run)

    assert f"readers already see what run {second.run.run} published" in str(
        refused.value
    )


def test_a_rollback_that_would_publish_what_one_withdrew_is_refused(
    tmp_path: Path,
) -> None:
    sleep, _, first, second = _revised(tmp_path=tmp_path)
    _rolled_back(tmp_path=tmp_path, sleep=sleep, to=first.run.run)
    store = _store(tmp_path=tmp_path)
    before = store.snapshot(at=None)

    with pytest.raises(RollbackError) as refused:
        _rolled_back(tmp_path=tmp_path, sleep=sleep, to=second.run.run)

    withdrawn = _built(output=second)[SALES, "2024"]
    assert f"{SALES} 2024 {withdrawn}" in str(refused.value)
    assert store.snapshot(at=None) == before


def test_a_rollback_needs_a_write_location() -> None:
    with pytest.raises(RollbackError) as refused:
        rollback(
            settings=Settings(
                env=Env.DEV, path_write=None, path_read=(), min_free_bytes=HEADROOM
            ),
            clock=sleeper().clock,
            code=CODE,
            to=RunId("20261101T020000Z-0000"),
        )

    assert "FRYER_PATH_WRITE" in str(refused.value)

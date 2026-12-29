from dataclasses import replace
from typing import TYPE_CHECKING

import pytest

from fryer.core.keys import expected_keys
from fryer.run.code import code_hashes
from fryer.run.key_filter import EVERY_KEY, KeyFilter
from fryer.run.next_plan import next_plan
from fryer.run.planner import Holdings
from fryer.run.proof import IN_FULL
from fryer.store.disk import DiskStore
from fryer.store.interface import StoreError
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
from fryer.store.manifests import CURRENT
from tests.fetch.local import sleeper
from tests.run.killed import KILLS, Stage, stopping
from tests.run.test_resume import _interrupt
from tests.run.test_runner import (
    CODE,
    FIXTURES,
    GOLDEN,
    KEPT_BOUNDS,
    ONLY_2013,
    ROOMY,
    SALES,
    _built,
    _graph,
    _ledger,
    _manifests,
    _refuse,
    _relabelled,
    _statuses,
    _store,
)
from tests.run.test_runner_promotion import (
    DECLARED,
    UPGRADED,
    _Night,
    _night,
    _promoting,
    _rebuilt,
    _seen,
)

if TYPE_CHECKING:
    from pathlib import Path

    from tests.fetch.local import Sleeper

ONLY_2024 = KeyFilter(assets=frozenset({SALES}), first="2024", last="2024")

# The moments of a promotion's publish, and after it, a run is killed at
PUBLISHING = (
    Stage.PUBLISH,
    Stage.SWAP,
    Stage.RECORD_PUBLISH,
    Stage.END,
    Stage.EXPORT,
    Stage.EXPORT_SWAP,
)


def _promote_steps(*, tmp_path: Path) -> list[StepRow]:
    return [
        step
        for step in _ledger(tmp_path=tmp_path).read(row_type=StepRow)
        if step.action == StepAction.PROMOTE
    ]


def _current_run(*, tmp_path: Path) -> str:
    return (tmp_path / "space" / ACCESS_CLASS / CURRENT).readlink().stem


@pytest.mark.parametrize("stage", PUBLISHING)
def test_a_promotion_killed_as_it_publishes_is_recorded_once_with_its_publish(
    tmp_path: Path, stage: Stage
) -> None:
    sleep, relabelled, rebuilt = _rebuilt(tmp_path=tmp_path)
    promoted = {key: content for (_, key), content in _built(output=rebuilt).items()}
    night = _night(graph=relabelled, code=CODE, goldens=DECLARED)
    with pytest.MonkeyPatch.context() as patched:
        stopping(kill=KILLS[stage], stop=_interrupt, patched=patched)
        with pytest.raises(KeyboardInterrupt):
            _promoting(tmp_path=tmp_path, sleep=sleep, night=night)
    # Readers see all of the asset old or all of it promoted, never a mix
    assert _seen(tmp_path=tmp_path) in (GOLDEN, promoted)

    resumed = _promoting(tmp_path=tmp_path, sleep=sleep, night=night)

    assert resumed.run.outcome == RunOutcome.SUCCEEDED
    assert _seen(tmp_path=tmp_path) == promoted
    # Promoted once, by the run whose publish readers see it in, and recorded
    # with that publish, whichever run told the ledger of it
    ((step),) = _promote_steps(tmp_path=tmp_path)
    assert (step.asset, step.outcome) == (SALES, StepOutcome.SUCCEEDED)
    # A declared change is rebuilt in full, so promoted under full, settled too
    assert step.proof() == IN_FULL
    assert step.run == _current_run(tmp_path=tmp_path)
    ledger = _ledger(tmp_path=tmp_path)
    assert step.run in {each.run for each in ledger.read(row_type=SnapshotEntryRow)}
    # Nothing built again, every manifest recorded, every version published
    (_, _, killed, _) = ledger.read(row_type=RunRow)
    assert StepAction.BUILD not in [
        each.action
        for each in ledger.read(row_type=StepRow)
        if each.run in {killed.run, resumed.run.run}
    ]
    published = {each.run for each in ledger.read(row_type=SnapshotEntryRow)}
    assert {name.removesuffix(".json") for name in _manifests(tmp_path=tmp_path)} == (
        published
    )
    assert _statuses(tmp_path=tmp_path) == [VersionStatus.PUBLISHED] * (
        len(FIXTURES) * 2
    )


def test_a_publish_killed_before_a_change_of_logic_is_not_taken_for_a_promotion(
    tmp_path: Path,
) -> None:
    # New data published under the logic readers see, then the next run given
    # other logic: readers see old logic before the publish and after it
    sleep = sleeper()
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    first = replace(_night(graph=graph, code=CODE, goldens=DECLARED), asked=ONLY_2013)
    _promoting(tmp_path=tmp_path, sleep=sleep, night=first)
    whole = replace(first, asked=EVERY_KEY)
    with pytest.MonkeyPatch.context() as patched:
        stopping(kill=KILLS[Stage.RECORD_PUBLISH], stop=_interrupt, patched=patched)
        with pytest.raises(KeyboardInterrupt):
            _promoting(tmp_path=tmp_path, sleep=sleep, night=whole)

    _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=replace(whole, graph=_relabelled(tmp_path=tmp_path, bounds=KEPT_BOUNDS)),
    )

    (_, killed, _) = _ledger(tmp_path=tmp_path).read(row_type=RunRow)
    assert killed.run in {
        each.run for each in _ledger(tmp_path=tmp_path).read(row_type=SnapshotEntryRow)
    }
    assert [step.run for step in _promote_steps(tmp_path=tmp_path)] == []


def _aliasing(*, tmp_path: Path) -> tuple[Sleeper, _Night]:
    # An asset ready to alias, with a new key built unpublished beside it
    sleep = sleeper()
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    night = _night(graph=graph, code=CODE, goldens=DECLARED)
    _promoting(tmp_path=tmp_path, sleep=sleep, night=replace(night, asked=ONLY_2013))
    upgraded = replace(night, code=UPGRADED)
    # 2024 built new, unpublished as its asset's logic changed, then 2013
    # rebuilt to what readers see
    _promoting(tmp_path=tmp_path, sleep=sleep, night=replace(upgraded, asked=ONLY_2024))
    _promoting(tmp_path=tmp_path, sleep=sleep, night=replace(upgraded, asked=ONLY_2013))
    assert _seen(tmp_path=tmp_path) == {"2013": GOLDEN["2013"]}
    return sleep, upgraded


def test_an_alias_leaves_its_new_key_to_the_plan_and_its_budget(
    tmp_path: Path,
) -> None:
    sleep, upgraded = _aliasing(tmp_path=tmp_path)
    no_keys = replace(upgraded, budget=ROOMY.model_copy(update={"keys": 0}))
    expected = expected_keys(graph=upgraded.graph, clock=sleep.clock, discovered={})
    ledger = _ledger(tmp_path=tmp_path)
    # What fryer plan shows, which decides no promotion
    previewed = next_plan(
        planned_at=sleep.clock.now(),
        expected=expected,
        hashes=code_hashes(graph=upgraded.graph, code=UPGRADED, assets=expected),
        holdings=Holdings(
            snapshot=dict(_store(tmp_path=tmp_path).snapshot(at=None)),
            versions=ledger.read(row_type=VersionRow),
            steps=ledger.read(row_type=StepRow),
        ),
        changed={},
        budget=no_keys.budget,
        asked=EVERY_KEY,
        proofs={},
    )
    (left,) = [
        each
        for each in previewed.output.keys
        if (each.asset, each.key) == (SALES, "2024")
    ]
    assert previewed.taken == ()
    assert "left for a later run, past the run's key budget" in left.reason

    aliased = _promoting(tmp_path=tmp_path, sleep=sleep, night=no_keys)

    # The run aliases, and leaves the new key as the plan said it would
    assert [step.run for step in _promote_steps(tmp_path=tmp_path)] == [aliased.run.run]
    assert _built(output=aliased) == {}
    assert _seen(tmp_path=tmp_path) == {"2013": GOLDEN["2013"]}

    published = _promoting(tmp_path=tmp_path, sleep=sleep, night=upgraded)

    assert _built(output=published) == {(SALES, "2024"): GOLDEN["2024"]}
    assert _seen(tmp_path=tmp_path) == GOLDEN


def test_an_alias_is_recorded_when_decided_and_its_new_key_published_later(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sleep, upgraded = _aliasing(tmp_path=tmp_path)
    with monkeypatch.context() as patched:
        patched.setattr(DiskStore, "publish", _refuse)
        with pytest.raises(StoreError):
            _promoting(tmp_path=tmp_path, sleep=sleep, night=upgraded)
    stopped = _ledger(tmp_path=tmp_path).read(row_type=RunRow)[-1]

    # Readers see no key they saw change, so the alias stands, though its new
    # key was not published
    assert [(step.run, step.outcome) for step in _promote_steps(tmp_path=tmp_path)] == [
        (stopped.run, StepOutcome.SUCCEEDED)
    ]
    assert _seen(tmp_path=tmp_path) == {"2013": GOLDEN["2013"]}

    published = _promoting(tmp_path=tmp_path, sleep=sleep, night=upgraded)

    # The new key published as any new key is, with no build and no decision
    assert published.run.outcome == RunOutcome.SUCCEEDED
    assert _seen(tmp_path=tmp_path) == GOLDEN
    assert _built(output=published) == {(SALES, "2024"): GOLDEN["2024"]}
    assert StepAction.BUILD not in [
        step.action
        for step in _ledger(tmp_path=tmp_path).read(row_type=StepRow)
        if step.run == published.run.run
    ]
    assert len(_promote_steps(tmp_path=tmp_path)) == 1

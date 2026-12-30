from dataclasses import dataclass, replace
from datetime import timedelta
from typing import TYPE_CHECKING

import pytest

from fryer.core.golden import Golden
from fryer.core.graph import load_graph
from fryer.core.ids import RunId
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.run.key_filter import EVERY_KEY
from fryer.run.runner import run
from fryer.run.status import status
from fryer.store.disk import DiskStore
from fryer.store.exported import exported
from fryer.store.interface import StoreError
from fryer.store.ledger_export import (
    RunOutcome,
    RunRow,
    StepAction,
    StepOutcome,
    StepRow,
    VersionStatus,
)
from fryer.store.lookup import ACCESS_CLASS
from tests.fetch.local import mock_transport, sleeper
from tests.run.goldens import UNDECLARED, FixedGoldens
from tests.run.headroom import PLENTY
from tests.run.test_runner import (
    CODE,
    FIXTURES,
    GOLDEN,
    KEPT_BOUNDS,
    ONLY_2013,
    ROOMY,
    SALES,
    _built,
    _fixture_routes,
    _graph,
    _held,
    _ledger,
    _manifests,
    _refund,
    _refuse,
    _relabelled,
    _settings,
    _statuses,
    _store,
    _waiver,
    _with_2013,
    _with_2024,
)

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from fryer.core.graph import Graph
    from fryer.core.ids import ContentHash
    from fryer.run.budget import Budget
    from fryer.run.code import Code
    from fryer.run.declared import Goldens
    from fryer.run.key_filter import KeyFilter
    from fryer.run.output import RunOutput
    from fryer.validate.waiver import Waiver
    from tests.fetch.local import Routes, Sleeper

# The pull request that relabels the sales updated their golden, as the one
# command that writes goldens does when a change alters the data
DECLARED = FixedGoldens(
    now_held={SALES: Golden(content={"2013": "a" * 64})},
    commits={CODE.git_sha: {SALES: Golden(content={"2013": "b" * 64})}},
)
# A newer environment, which changes every data id and no key's rows
UPGRADED = CODE.model_copy(update={"environment_hash": "f" * 64})


@dataclass(frozen=True, kw_only=True)
class _Night:
    # What one run is given, but the settings
    graph: Graph
    routes: Routes
    code: Code
    goldens: Goldens
    waivers: Sequence[Waiver]
    asked: KeyFilter
    budget: Budget


def _promoting(*, tmp_path: Path, sleep: Sleeper, night: _Night) -> RunOutput:
    sleep.clock.advance(by=timedelta(days=1))
    with HttpClient(
        transport=mock_transport(routes=night.routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return run(
            settings=_settings(tmp_path=tmp_path),
            graph=night.graph,
            clock=sleep.clock,
            client=client,
            code=night.code,
            budget=night.budget,
            waivers=night.waivers,
            asked=night.asked,
            goldens=night.goldens,
            free_space=PLENTY,
        )


def _night(*, graph: Graph, code: Code, goldens: Goldens) -> _Night:
    return _Night(
        graph=graph,
        routes=_fixture_routes(),
        code=code,
        goldens=goldens,
        waivers=(),
        asked=EVERY_KEY,
        budget=ROOMY,
    )


def _rebuilt(*, tmp_path: Path) -> tuple[Sleeper, Graph, RunOutput]:
    # Published, then rebuilt unpublished by a change of config that changes
    # every key's rows
    sleep = sleeper()
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=_night(graph=graph, code=CODE, goldens=UNDECLARED),
    )
    relabelled = _relabelled(tmp_path=tmp_path, bounds=KEPT_BOUNDS)
    rebuilt = _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=_night(graph=relabelled, code=CODE, goldens=UNDECLARED),
    )
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == GOLDEN
    return sleep, relabelled, rebuilt


def _promotions(*, tmp_path: Path, run: str) -> list[tuple[str | None, StepOutcome]]:
    return [
        (step.asset, step.outcome)
        for step in _ledger(tmp_path=tmp_path).read(row_type=StepRow)
        if step.run == run and step.action == StepAction.PROMOTE
    ]


def _decided_under(*, tmp_path: Path, run: str) -> list[str | None]:
    # The proof level each promote step of the run recorded, as it is named
    return [
        None if level is None else level.named()
        for level in (
            step.proof()
            for step in _ledger(tmp_path=tmp_path).read(row_type=StepRow)
            if step.run == run and step.action == StepAction.PROMOTE
        )
    ]


def _status_holds(*, tmp_path: Path, sleep: Sleeper) -> list[tuple[str, str]]:
    reported = status(
        checked_at=sleep.clock.now(),
        exported=exported(root=tmp_path / "space" / ACCESS_CLASS),
    )
    return [(each.asset, each.reason) for each in reported.held_assets]


def _seen(*, tmp_path: Path) -> dict[str, ContentHash]:
    return dict(_store(tmp_path=tmp_path).resolve(asset=SALES))


def test_a_no_op_refactor_aliases_and_publishes_nothing(tmp_path: Path) -> None:
    sleep = sleeper()
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    first = _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=_night(graph=graph, code=CODE, goldens=UNDECLARED),
    )
    _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=_night(graph=graph, code=UPGRADED, goldens=UNDECLARED),
    )

    aliased = _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=_night(graph=graph, code=UPGRADED, goldens=UNDECLARED),
    )

    # Nothing was declared, and nothing needed to be
    assert aliased.run.outcome == RunOutcome.SUCCEEDED
    assert aliased.results == ()
    assert _promotions(tmp_path=tmp_path, run=aliased.run.run) == [
        (SALES, StepOutcome.SUCCEEDED)
    ]
    # The new data ids are recorded against the objects readers already see
    assert _statuses(tmp_path=tmp_path) == [
        *[VersionStatus.PUBLISHED] * len(FIXTURES),
        *[VersionStatus.ALIASED] * len(FIXTURES),
    ]
    assert _manifests(tmp_path=tmp_path) == [f"{first.run.run}.json"]
    assert _seen(tmp_path=tmp_path) == GOLDEN

    again = _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=_night(graph=graph, code=UPGRADED, goldens=UNDECLARED),
    )

    # Decided once: the asset no longer waits for anything
    assert again.results == ()
    assert _promotions(tmp_path=tmp_path, run=again.run.run) == []


def test_a_declared_change_promotes_the_asset_as_a_whole(tmp_path: Path) -> None:
    sleep, relabelled, rebuilt = _rebuilt(tmp_path=tmp_path)
    before = _manifests(tmp_path=tmp_path)

    promoted = _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=_night(graph=relabelled, code=CODE, goldens=DECLARED),
    )

    assert promoted.run.outcome == RunOutcome.SUCCEEDED
    assert _promotions(tmp_path=tmp_path, run=promoted.run.run) == [
        (SALES, StepOutcome.SUCCEEDED)
    ]
    # Every key published at once, as they were rebuilt, with no build again
    assert _built(output=promoted) == _built(output=rebuilt)
    assert StepAction.BUILD not in [
        step.action
        for step in _ledger(tmp_path=tmp_path).read(row_type=StepRow)
        if step.run == promoted.run.run
    ]
    assert _manifests(tmp_path=tmp_path) == [*before, f"{promoted.run.run}.json"]
    # Readers saw all of the old, and now see all of the new: no snapshot
    # holds a mix
    store = _store(tmp_path=tmp_path)
    (old,) = before
    assert (
        dict(store.resolve(asset=SALES, at=RunId(old.removesuffix(".json")))) == GOLDEN
    )
    assert _seen(tmp_path=tmp_path) == {
        key: content for (_, key), content in _built(output=rebuilt).items()
    }
    assert _statuses(tmp_path=tmp_path) == [VersionStatus.PUBLISHED] * (
        len(FIXTURES) * 2
    )


def test_a_key_promoted_the_night_its_raw_moves_is_built_again_and_reported_once(
    tmp_path: Path,
) -> None:
    # As Land Registry's current year, whose file the source changes monthly
    sleep = sleeper()
    data = FIXTURES["2013"].read_bytes()
    moved = data.replace(b'"185000"', b'"185001"', 1)
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    night = replace(
        _night(graph=graph, code=CODE, goldens=UNDECLARED),
        routes=_with_2013(data=data, etag='"v1"'),
    )
    _promoting(tmp_path=tmp_path, sleep=sleep, night=night)
    relabelled = replace(
        night, graph=_relabelled(tmp_path=tmp_path, bounds=KEPT_BOUNDS)
    )
    rebuilt = _promoting(tmp_path=tmp_path, sleep=sleep, night=relabelled)

    promoted = _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=replace(
            relabelled,
            routes=_with_2013(data=moved, etag='"v2"'),
            goldens=DECLARED,
        ),
    )

    assert promoted.run.outcome == RunOutcome.SUCCEEDED
    assert _promotions(tmp_path=tmp_path, run=promoted.run.run) == [
        (SALES, StepOutcome.SUCCEEDED)
    ]
    # 2013 as built from the raw that moved, with the logic promoted, once
    assert sorted(
        result.key for result in promoted.results if result.asset == SALES
    ) == ["2013", "2024"]
    built = _built(output=promoted)
    assert built[SALES, "2013"] != _built(output=rebuilt)[SALES, "2013"]
    assert _seen(tmp_path=tmp_path) == {
        "2013": built[SALES, "2013"],
        "2024": _built(output=rebuilt)[SALES, "2024"],
    }


def test_a_promotion_is_recorded_only_with_its_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sleep, relabelled, rebuilt = _rebuilt(tmp_path=tmp_path)
    night = _night(graph=relabelled, code=CODE, goldens=DECLARED)
    with monkeypatch.context() as patched:
        patched.setattr(DiskStore, "publish", _refuse)
        with pytest.raises(StoreError):
            _promoting(tmp_path=tmp_path, sleep=sleep, night=night)
    stopped = _ledger(tmp_path=tmp_path).read(row_type=RunRow)[-1]

    # Nothing reached readers, so the ledger says nothing moved
    assert stopped.outcome == RunOutcome.INTERRUPTED
    assert _promotions(tmp_path=tmp_path, run=stopped.run) == []
    assert _seen(tmp_path=tmp_path) == GOLDEN

    promoted = _promoting(tmp_path=tmp_path, sleep=sleep, night=night)

    assert _promotions(tmp_path=tmp_path, run=promoted.run.run) == [
        (SALES, StepOutcome.SUCCEEDED)
    ]
    assert _built(output=promoted) == _built(output=rebuilt)


def test_an_undeclared_change_holds_the_asset_until_it_is_declared(
    tmp_path: Path,
) -> None:
    sleep, relabelled, rebuilt = _rebuilt(tmp_path=tmp_path)
    before = _manifests(tmp_path=tmp_path)

    held = _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=_night(graph=relabelled, code=CODE, goldens=UNDECLARED),
    )

    # Readers keep all of what they see, and the run says it is held
    assert held.run.outcome == RunOutcome.HELD
    assert held.results == ()
    assert _manifests(tmp_path=tmp_path) == before
    assert _seen(tmp_path=tmp_path) == GOLDEN
    ((asset, reason),) = _status_holds(tmp_path=tmp_path, sleep=sleep)
    assert asset == SALES
    assert "2 of 2 keys rebuilt differ" in reason
    assert f"golden.toml is unchanged since commit {CODE.git_sha}" in reason
    assert "2024: as many rows; old_new: changed" in reason

    again = _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=_night(graph=relabelled, code=CODE, goldens=UNDECLARED),
    )

    # Held each run, with nothing rebuilt, until the change is declared
    assert again.run.outcome == RunOutcome.HELD
    assert again.results == ()

    declared = _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=_night(graph=relabelled, code=CODE, goldens=DECLARED),
    )

    assert declared.run.outcome == RunOutcome.SUCCEEDED
    assert _built(output=declared) == _built(output=rebuilt)
    assert _status_holds(tmp_path=tmp_path, sleep=sleep) == []


def test_a_hold_whose_change_is_undone_stands_no_more(tmp_path: Path) -> None:
    sleep, relabelled, _ = _rebuilt(tmp_path=tmp_path)
    _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=_night(graph=relabelled, code=CODE, goldens=UNDECLARED),
    )

    undone = _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=_night(
            graph=load_graph(directory=tmp_path / "datasets"),
            code=CODE,
            goldens=UNDECLARED,
        ),
    )

    # Readers see what the code builds now, so nothing waits for promotion
    assert undone.run.outcome == RunOutcome.SUCCEEDED
    assert undone.results == ()
    assert _promotions(tmp_path=tmp_path, run=undone.run.run) == [
        (SALES, StepOutcome.SKIPPED)
    ]
    # The end of a hold decides nothing, so is under no proof level
    assert _decided_under(tmp_path=tmp_path, run=undone.run.run) == [None]
    assert _status_holds(tmp_path=tmp_path, sleep=sleep) == []


def test_a_backfill_of_part_of_an_asset_decides_nothing_for_it(
    tmp_path: Path,
) -> None:
    sleep, relabelled, _ = _rebuilt(tmp_path=tmp_path)
    night = _night(graph=relabelled, code=CODE, goldens=DECLARED)

    backfill = _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=replace(night, asked=ONLY_2013),
    )

    assert _promotions(tmp_path=tmp_path, run=backfill.run.run) == []
    assert _seen(tmp_path=tmp_path) == GOLDEN


def test_a_declared_change_promotes_past_a_new_key_a_validator_holds(
    tmp_path: Path,
) -> None:
    # As Land Registry after a declared change to its cleaning: every year
    # readers see is rebuilt to other content, and a year readers have never
    # seen is held by a check that a waiver releases
    sleep = sleeper()
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    refunds = _with_2024(data=_refund())
    _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=_Night(
            graph=graph,
            routes=refunds,
            code=CODE,
            goldens=DECLARED,
            waivers=(),
            asked=ONLY_2013,
            budget=ROOMY,
        ),
    )
    relabelled = _relabelled(tmp_path=tmp_path, bounds=KEPT_BOUNDS)
    changed = _Night(
        graph=relabelled,
        routes=refunds,
        code=CODE,
        goldens=DECLARED,
        waivers=(),
        asked=EVERY_KEY,
        budget=ROOMY,
    )
    rebuilt = _promoting(tmp_path=tmp_path, sleep=sleep, night=changed)
    (refund,) = _held(output=rebuilt)
    assert refund.key == "2024"
    new_2013 = _built(output=rebuilt)[SALES, "2013"]

    promoted = _promoting(tmp_path=tmp_path, sleep=sleep, night=changed)

    # The new key holds nothing back, as readers see nothing of it
    assert _promotions(tmp_path=tmp_path, run=promoted.run.run) == [
        (SALES, StepOutcome.SUCCEEDED)
    ]
    assert _built(output=promoted) == {(SALES, "2013"): new_2013}
    assert _seen(tmp_path=tmp_path) == {"2013": new_2013}
    assert promoted.run.outcome == RunOutcome.HELD

    released = _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=replace(changed, waivers=(_waiver(held=refund),)),
    )

    # Of the same logic as the rest now, so published as soon as it is waived
    assert released.run.outcome == RunOutcome.SUCCEEDED
    assert _seen(tmp_path=tmp_path) == {
        "2013": new_2013,
        "2024": refund.content_hash,
    }


def test_a_new_key_released_the_night_its_asset_is_promoted_moves_with_it(
    tmp_path: Path,
) -> None:
    sleep = sleeper()
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    refunds = _with_2024(data=_refund())
    first = _Night(
        graph=graph,
        routes=refunds,
        code=CODE,
        goldens=DECLARED,
        waivers=(),
        asked=ONLY_2013,
        budget=ROOMY,
    )
    _promoting(tmp_path=tmp_path, sleep=sleep, night=first)
    changed = replace(
        first,
        graph=_relabelled(tmp_path=tmp_path, bounds=KEPT_BOUNDS),
        asked=EVERY_KEY,
    )
    rebuilt = _promoting(tmp_path=tmp_path, sleep=sleep, night=changed)
    (refund,) = _held(output=rebuilt)

    promoted = _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=replace(changed, waivers=(_waiver(held=refund),)),
    )

    # Released first, unpublished as its asset's logic changed, then published
    # with the rest of the asset, each said once
    assert _built(output=promoted) == {
        (SALES, "2024"): refund.content_hash,
        (SALES, "2013"): _built(output=rebuilt)[SALES, "2013"],
    }
    assert _seen(tmp_path=tmp_path) == {
        "2013": _built(output=rebuilt)[SALES, "2013"],
        "2024": refund.content_hash,
    }

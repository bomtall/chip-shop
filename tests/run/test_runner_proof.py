from dataclasses import replace
from typing import TYPE_CHECKING

from fryer.core.graph import load_graph
from fryer.run.code import code_hashes
from fryer.run.proof import proved
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import (
    RunOutcome,
    StepAction,
    StepOutcome,
    StepRow,
    VersionRow,
    VersionStatus,
)
from tests.fetch.local import sleeper
from tests.run.goldens import UNDECLARED
from tests.run.test_runner import (
    CODE,
    FIXTURES,
    GOLDEN,
    KEPT_BOUNDS,
    SALES,
    _built,
    _graph,
    _ledger,
    _manifests,
    _relabelled,
    _routes,
    _statuses,
    _tagged,
)
from tests.run.test_runner_promotion import (
    DECLARED,
    UPGRADED,
    _decided_under,
    _night,
    _promoting,
    _promotions,
    _seen,
    _status_holds,
)

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.graph import Graph
    from fryer.run.code import Code
    from fryer.run.output import RunOutput
    from tests.fetch.local import Routes, Sleeper


def _verifying(*, tmp_path: Path, verify: str) -> Graph:
    # The fixture's declaration with its proof level given, which is no part
    # of any key's data id, so a change of it rebuilds nothing
    _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    path = tmp_path / "datasets" / f"{SALES}.toml"
    text = path.read_text(encoding="utf-8")
    path.write_text(
        text.replace("\nattribution = ", f'\nverify = "{verify}"\nattribution = ', 1),
        encoding="utf-8",
    )
    return load_graph(directory=tmp_path / "datasets")


def _builds(*, tmp_path: Path, output: RunOutput) -> list[str]:
    return sorted(
        step.key
        for step in _ledger(tmp_path=tmp_path).read(row_type=StepRow)
        if step.run == output.run.run
        and step.action == StepAction.BUILD
        and step.key is not None
    )


def _published(*, tmp_path: Path, sleep: Sleeper, graph: Graph) -> None:
    _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=_night(graph=graph, code=CODE, goldens=UNDECLARED),
    )


def test_examples_alias_a_no_op_with_no_rebuild(tmp_path: Path) -> None:
    sleep = sleeper()
    graph = _verifying(tmp_path=tmp_path, verify="examples")
    _published(tmp_path=tmp_path, sleep=sleep, graph=graph)
    before = _manifests(tmp_path=tmp_path)

    aliased = _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=_night(graph=graph, code=UPGRADED, goldens=UNDECLARED),
    )

    # Its goldens say nothing changed, which examples takes as proof
    assert aliased.run.outcome == RunOutcome.SUCCEEDED
    assert aliased.results == ()
    assert _builds(tmp_path=tmp_path, output=aliased) == []
    assert _promotions(tmp_path=tmp_path, run=aliased.run.run) == [
        (SALES, StepOutcome.SUCCEEDED)
    ]
    assert _decided_under(tmp_path=tmp_path, run=aliased.run.run) == ["examples"]
    assert _statuses(tmp_path=tmp_path) == [
        *[VersionStatus.PUBLISHED] * len(FIXTURES),
        *[VersionStatus.ALIASED] * len(FIXTURES),
    ]
    assert _manifests(tmp_path=tmp_path) == before
    assert _seen(tmp_path=tmp_path) == GOLDEN

    again = _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=_night(graph=graph, code=UPGRADED, goldens=UNDECLARED),
    )

    # The aliases stand for the new logic, so nothing waits
    assert again.results == ()
    assert _promotions(tmp_path=tmp_path, run=again.run.run) == []


def test_examples_rebuild_a_declared_change_in_full(tmp_path: Path) -> None:
    sleep = sleeper()
    _published(
        tmp_path=tmp_path,
        sleep=sleep,
        graph=_verifying(tmp_path=tmp_path, verify="examples"),
    )
    relabelled = _relabelled(tmp_path=tmp_path, bounds=KEPT_BOUNDS)

    rebuilt = _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=_night(graph=relabelled, code=CODE, goldens=DECLARED),
    )

    # A promotion publishes every key as built now, so every key is rebuilt
    assert _builds(tmp_path=tmp_path, output=rebuilt) == sorted(FIXTURES)
    assert _seen(tmp_path=tmp_path) == GOLDEN

    promoted = _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=_night(graph=relabelled, code=CODE, goldens=DECLARED),
    )

    assert _promotions(tmp_path=tmp_path, run=promoted.run.run) == [
        (SALES, StepOutcome.SUCCEEDED)
    ]
    # Declared, so decided under full whatever the declaration says
    assert _decided_under(tmp_path=tmp_path, run=promoted.run.run) == ["full"]
    assert _seen(tmp_path=tmp_path) == {
        key: content for (_, key), content in _built(output=rebuilt).items()
    }


def test_keys_rebuild_that_many_keys_and_alias_the_rest(tmp_path: Path) -> None:
    sleep = sleeper()
    graph = _verifying(tmp_path=tmp_path, verify="keys:1")
    _published(tmp_path=tmp_path, sleep=sleep, graph=graph)
    before = _manifests(tmp_path=tmp_path)
    night = _night(graph=graph, code=UPGRADED, goldens=UNDECLARED)

    sampled = _promoting(tmp_path=tmp_path, sleep=sleep, night=night)

    (key,) = _builds(tmp_path=tmp_path, output=sampled)
    assert key in FIXTURES
    assert _promotions(tmp_path=tmp_path, run=sampled.run.run) == []

    aliased = _promoting(tmp_path=tmp_path, sleep=sleep, night=night)

    # The key rebuilt came out as readers see it, so the asset aliases whole:
    # the other key's new data id is recorded with no rebuild
    assert aliased.run.outcome == RunOutcome.SUCCEEDED
    assert _builds(tmp_path=tmp_path, output=aliased) == []
    assert _promotions(tmp_path=tmp_path, run=aliased.run.run) == [
        (SALES, StepOutcome.SUCCEEDED)
    ]
    assert _decided_under(tmp_path=tmp_path, run=aliased.run.run) == ["keys:1"]
    versions = _ledger(tmp_path=tmp_path).read(row_type=VersionRow)
    assert sorted(
        (each.key, each.run == sampled.run.run)
        for each in versions
        if each.status == VersionStatus.ALIASED
    ) == sorted((each, each == key) for each in FIXTURES)
    assert _manifests(tmp_path=tmp_path) == before
    assert _seen(tmp_path=tmp_path) == GOLDEN

    again = _promoting(tmp_path=tmp_path, sleep=sleep, night=night)

    assert again.results == ()
    assert _builds(tmp_path=tmp_path, output=again) == []


def test_keys_hold_a_change_found_until_declared_then_rebuild_the_rest(
    tmp_path: Path,
) -> None:
    sleep = sleeper()
    _published(
        tmp_path=tmp_path,
        sleep=sleep,
        graph=_verifying(tmp_path=tmp_path, verify="keys:1"),
    )
    relabelled = _relabelled(tmp_path=tmp_path, bounds=KEPT_BOUNDS)
    undeclared = _night(graph=relabelled, code=CODE, goldens=UNDECLARED)
    sampled = _promoting(tmp_path=tmp_path, sleep=sleep, night=undeclared)
    (key,) = _builds(tmp_path=tmp_path, output=sampled)

    held = _promoting(tmp_path=tmp_path, sleep=sleep, night=undeclared)

    # The one key rebuilt differs, so nothing is aliased on its word
    assert held.run.outcome == RunOutcome.HELD
    ((asset, reason),) = _status_holds(tmp_path=tmp_path, sleep=sleep)
    assert asset == SALES
    assert "1 of 1 keys rebuilt differ" in reason
    assert _decided_under(tmp_path=tmp_path, run=held.run.run) == ["keys:1"]
    assert _seen(tmp_path=tmp_path) == GOLDEN

    declared = _night(graph=relabelled, code=CODE, goldens=DECLARED)
    rest = _promoting(tmp_path=tmp_path, sleep=sleep, night=declared)

    # Declared, so rebuilt in full: only what was not rebuilt yet
    assert _builds(tmp_path=tmp_path, output=rest) == [
        each for each in sorted(FIXTURES) if each != key
    ]
    assert _seen(tmp_path=tmp_path) == GOLDEN

    promoted = _promoting(tmp_path=tmp_path, sleep=sleep, night=declared)

    assert _promotions(tmp_path=tmp_path, run=promoted.run.run) == [
        (SALES, StepOutcome.SUCCEEDED)
    ]
    assert _seen(tmp_path=tmp_path) == {
        key: _built(output=sampled)[SALES, key],
        **{
            each: content
            for (_, each), content in _built(output=rest).items()
            if each != key
        },
    }


def _left_unrebuilt(*, graph: Graph, code: Code) -> str:
    # The one key keys:1 does not draw. The draw follows the hash of fryer's
    # own source, so any change to it may draw the other key
    hashes = code_hashes(graph=graph, code=code, assets=[SALES]).tables[SALES]
    refs = [KeyRef(asset=SALES, key=key) for key in FIXTURES]
    drawn = proved(keys=refs, hashes=hashes, level=graph.declarations[SALES].proof())
    (left,) = [ref.key for ref in refs if ref not in drawn]
    return left


def _dearer(*, data: bytes) -> bytes:
    # The first sale a pound dearer, as a revised file would give it
    first, rest = data.split(b"\n", 1)
    fields = first.split(b'","')
    fields[1] = str(int(fields[1]) + 1).encode()
    return b'","'.join(fields) + b"\n" + rest


def _served_with(*, key: str, data: bytes, etag: str) -> Routes:
    return _routes(
        files={
            each: _tagged(data=data, etag=etag)
            if each == key
            else _tagged(data=path.read_bytes(), etag='"v1"')
            for each, path in FIXTURES.items()
        }
    )


def test_keys_rebuild_a_key_whose_raw_moved_rather_than_trust_it(
    tmp_path: Path,
) -> None:
    sleep = sleeper()
    graph = _verifying(tmp_path=tmp_path, verify="keys:1")
    key = _left_unrebuilt(graph=graph, code=UPGRADED)
    data = FIXTURES[key].read_bytes()
    first = _promoting(
        tmp_path=tmp_path,
        sleep=sleep,
        night=replace(
            _night(graph=graph, code=CODE, goldens=UNDECLARED),
            routes=_served_with(key=key, data=data, etag='"v1"'),
        ),
    )
    night = replace(
        _night(graph=graph, code=UPGRADED, goldens=UNDECLARED),
        routes=_served_with(key=key, data=_dearer(data=data), etag='"v2"'),
    )

    moved = _promoting(tmp_path=tmp_path, sleep=sleep, night=night)

    # keys:1 draws the other key alone; this one's raw is refetched, so trusted
    # it would be aliased as built from raw it never read, and readers kept it
    # for good
    assert _builds(tmp_path=tmp_path, output=moved) == sorted(FIXTURES)

    held = _promoting(tmp_path=tmp_path, sleep=sleep, night=night)

    # Its rebuild differs, which no golden declares, as under full
    assert _promotions(tmp_path=tmp_path, run=held.run.run) == [
        (SALES, StepOutcome.HELD)
    ]
    assert not any(
        each.key == key and each.status == VersionStatus.ALIASED
        for each in _ledger(tmp_path=tmp_path).read(row_type=VersionRow)
    )
    assert _seen(tmp_path=tmp_path)[key] == _built(output=first)[SALES, key]

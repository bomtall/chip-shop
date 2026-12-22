from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.core.graph import Graph, load_graph
from fryer.core.keys import expected_keys
from fryer.core.settings import Env, Settings
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.run import build as build_module
from fryer.run import runner as runner_module
from fryer.run.code import Code, CodeHashes, UnsupportedError, code_hashes
from fryer.run.lock import LockError, write_lock
from fryer.run.output import Built, Failed, KeyState, RunOutput, Skipped
from fryer.run.planner import Holdings, plan
from fryer.run.runner import LEDGER, RunError, run
from fryer.store.disk import DiskStore
from fryer.store.interface import KeyRef, StoreError
from fryer.store.ledger import Ledger
from fryer.store.ledger_export import (
    FetchRow,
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
)
from fryer.store.lookup import ACCESS_CLASS
from fryer.store.manifests import MANIFESTS
from tests.examples.golden import DATASETS, fixtures, read_golden
from tests.fetch.local import (
    CSV,
    NOT_FOUND,
    Reply,
    Routes,
    Sleeper,
    mock_transport,
    sleeper,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.clock import Clock
    from fryer.core.ids import ContentHash, RunId

SALES = "land_registry.price_paid"
RAW = f"raw.{SALES}"
LAND_REGISTRY = "publicdata.landregistry.gov.uk.s3-website-eu-west-1.amazonaws.com"
FIXTURES = fixtures(asset=SALES)
GOLDEN = read_golden(asset=SALES).content
# The declaration lists every year since 1995; a run on the fixture expects
# only the years the fixture holds, so its keys are given as static values.
# Nothing else changes, and the keys are no part of what a key's rows are
RANGE = 'kind = "range"\nstep = "year"\nstart = "1995"\n'
CODE = Code(
    source=Path(__file__).parents[2] / "src",
    environment_hash="e" * 64,
    git_sha="0" * 40,
    git_dirty=False,
    image_digest=None,
)


def _graph(*, tmp_path: Path, keys: tuple[str, ...]) -> Graph:
    text = (DATASETS / f"{SALES}.toml").read_text(encoding="utf-8")
    assert RANGE in text
    listed = ", ".join(f'"{key}"' for key in keys)
    folder = tmp_path / "datasets"
    folder.mkdir(exist_ok=True)
    (folder / f"{SALES}.toml").write_text(
        text.replace(RANGE, f'kind = "static"\nvalues = [{listed}]\n'),
        encoding="utf-8",
    )
    return load_graph(directory=folder)


def _routes(*, files: Mapping[str, Reply]) -> Routes:
    # Each file at the published url, which moves it to prod1, as the source does
    replies: dict[str, list[Reply]] = {}
    for key, reply in files.items():
        asked = f"http://prod.{LAND_REGISTRY}/pp-{key}.csv"
        moved = f"http://prod1.{LAND_REGISTRY}/pp-{key}.csv"
        replies[asked] = [Reply(status=301, headers={"location": moved})]
        replies[moved] = [reply]
    return Routes(replies=replies)


def _served(*, data: bytes) -> Reply:
    return Reply(status=200, headers={"content-type": CSV}, body=data)


def _fixture_routes() -> Routes:
    return _routes(
        files={key: _served(data=path.read_bytes()) for key, path in FIXTURES.items()}
    )


def _settings(*, tmp_path: Path) -> Settings:
    return Settings(env=Env.DEV, path_write=tmp_path / "space", path_read=())


def _run(*, tmp_path: Path, graph: Graph, routes: Routes, sleep: Sleeper) -> RunOutput:
    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return run(
            settings=_settings(tmp_path=tmp_path),
            graph=graph,
            clock=sleep.clock,
            client=client,
            code=CODE,
        )


def _store(*, tmp_path: Path) -> DiskStore:
    return DiskStore(location=tmp_path / "space")


def _ledger(*, tmp_path: Path) -> Ledger:
    return Ledger(folder=tmp_path / "space" / LEDGER)


def _exported(*, tmp_path: Path) -> dict[Table, pl.DataFrame]:
    root = tmp_path / "space" / ACCESS_CLASS
    frames = scan_export(path=current_export(root=root))
    return {table: frame.collect() for table, frame in frames.items()}


def _manifests(*, tmp_path: Path) -> list[str]:
    folder = tmp_path / "space" / ACCESS_CLASS / MANIFESTS
    return sorted(path.name for path in folder.iterdir())


def _states(*, tmp_path: Path, graph: Graph, clock: Clock) -> set[KeyState]:
    # What the planner makes of what a run saved, judged as the next run would
    expected = expected_keys(graph=graph, clock=clock, discovered={})
    ledger = _ledger(tmp_path=tmp_path)
    planned = plan(
        planned_at=clock.now(),
        expected=expected,
        hashes=code_hashes(graph=graph, code=CODE, assets=expected).tables,
        holdings=Holdings(
            snapshot=dict(_store(tmp_path=tmp_path).snapshot(at=None)),
            versions=ledger.read(row_type=VersionRow),
            steps=ledger.read(row_type=StepRow),
        ),
        unoffered=frozenset(),
    )
    return {each.state for each in planned.keys}


def _steps(*, tmp_path: Path, run: RunId) -> list[StepAction]:
    return [
        step.action
        for step in _ledger(tmp_path=tmp_path).read(row_type=StepRow)
        if step.run == run
    ]


def _statuses(*, tmp_path: Path) -> list[VersionStatus]:
    return [
        version.status
        for version in _ledger(tmp_path=tmp_path).read(row_type=VersionRow)
    ]


def _built(*, output: RunOutput) -> dict[tuple[str, str], ContentHash]:
    return {
        (result.asset, result.key): result.content_hash
        for result in output.results
        if isinstance(result, Built)
    }


def test_a_run_publishes_the_fixture_and_a_second_does_nothing(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    routes = _fixture_routes()
    sleep = sleeper()

    first = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert first.run.outcome == RunOutcome.SUCCEEDED
    assert first.run.ended_at is not None
    # Inputs first, and newest first within an asset (step 6.2)
    assert list(_built(output=first)) == [
        (RAW, "2024"),
        (RAW, "2013"),
        (SALES, "2024"),
        (SALES, "2013"),
    ]
    store = _store(tmp_path=tmp_path)
    assert dict(store.resolve(asset=SALES)) == GOLDEN
    assert list(store.resolve(asset=RAW)) == list(FIXTURES)
    exported = _exported(tmp_path=tmp_path)
    assert exported[Table.RUNS]["run"].to_list() == [first.run.run]
    assert sorted(exported[Table.VERSIONS]["content_hash"]) == sorted(GOLDEN.values())
    assert exported[Table.SNAPSHOT_ENTRIES].height == len(FIXTURES) * 2
    moved = f"http://prod1.{LAND_REGISTRY}/"
    assert all(url.startswith(moved) for url in exported[Table.FETCHES]["final_url"])
    assert _statuses(tmp_path=tmp_path) == [VersionStatus.PUBLISHED] * len(GOLDEN)
    asked = len(routes.seen)
    sleep.clock.advance(by=timedelta(days=1))

    second = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert second.results == ()
    assert second.run.outcome == RunOutcome.SUCCEEDED
    assert len(routes.seen) == asked
    assert _manifests(tmp_path=tmp_path) == [f"{first.run.run}.json"]
    assert dict(store.resolve(asset=SALES)) == GOLDEN
    exported = _exported(tmp_path=tmp_path)
    assert exported[Table.RUNS]["run"].to_list() == [first.run.run, second.run.run]
    steps = exported[Table.STEPS].filter(pl.col("run") == second.run.run)
    assert steps["action"].to_list() == [StepAction.PLAN]
    # Left alone because every key is current, not for any other state
    assert _states(tmp_path=tmp_path, graph=graph, clock=sleep.clock) == {
        KeyState.CURRENT
    }


def test_what_is_saved_as_each_step_finishes(tmp_path: Path) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()

    output = _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleep)

    steps = _ledger(tmp_path=tmp_path).read(row_type=StepRow)
    assert [(step.action, step.asset, step.key) for step in steps] == [
        (StepAction.PLAN, None, None),
        (StepAction.FETCH, RAW, "2024"),
        (StepAction.FETCH, RAW, "2013"),
        (StepAction.BUILD, SALES, "2024"),
        (StepAction.BUILD, SALES, "2013"),
        (StepAction.PUBLISH, None, None),
    ]
    assert {step.outcome for step in steps} == {StepOutcome.SUCCEEDED}
    fetched = [step for step in steps if step.action == StepAction.FETCH]
    assert [step.bytes_written for step in fetched] == [
        FIXTURES[key].stat().st_size for key in ("2024", "2013")
    ]
    assert _ledger(tmp_path=tmp_path).read(row_type=RunRow) == (output.run,)


def _refuse(*_: object, **__: object) -> None:
    msg = "the disk is full"
    raise StoreError(msg)


def test_a_run_stopped_before_it_publishes_stays_interrupted_and_the_next_finishes_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    with monkeypatch.context() as patched:
        patched.setattr(DiskStore, "publish", _refuse)
        with pytest.raises(StoreError):
            _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleep)
    (stopped,) = _ledger(tmp_path=tmp_path).read(row_type=RunRow)
    # Each key was saved as it was built, waiting for the publish
    saved = _statuses(tmp_path=tmp_path)
    sleep.clock.advance(by=timedelta(hours=1))
    routes = _fixture_routes()

    finished = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert stopped.outcome == RunOutcome.INTERRUPTED
    assert stopped.ended_at is None
    assert saved == [VersionStatus.PENDING] * len(GOLDEN)
    # Taken up as saved: nothing fetched or built again, only published
    assert routes.seen == []
    assert _steps(tmp_path=tmp_path, run=finished.run.run) == [
        StepAction.PLAN,
        StepAction.PUBLISH,
    ]
    assert len(_built(output=finished)) == len(FIXTURES) * 2
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == GOLDEN
    assert _statuses(tmp_path=tmp_path) == [VersionStatus.PUBLISHED] * len(GOLDEN)


def test_a_run_killed_part_way_loses_only_the_key_in_flight(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    builds: list[str] = []
    build_key = build_module.build_key

    def killed_at_the_second(**kwargs: object) -> object:
        builds.append("build")
        if len(builds) == len(FIXTURES):
            raise KeyboardInterrupt
        return build_key(**kwargs)  # ty: ignore[invalid-argument-type]

    with monkeypatch.context() as patched:
        patched.setattr(runner_module, "build_key", killed_at_the_second)
        with pytest.raises(KeyboardInterrupt):
            _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleep)
    sleep.clock.advance(by=timedelta(hours=1))
    routes = _fixture_routes()

    finished = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert routes.seen == []
    assert _steps(tmp_path=tmp_path, run=finished.run.run) == [
        StepAction.PLAN,
        StepAction.BUILD,
        StepAction.PUBLISH,
    ]
    built = [
        (step.asset, step.key)
        for step in _ledger(tmp_path=tmp_path).read(row_type=StepRow)
        if step.run == finished.run.run and step.action == StepAction.BUILD
    ]
    # Newest first, so the key killed in flight was the older one
    assert built == [(SALES, "2013")]
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == GOLDEN


def test_saved_raw_the_store_no_longer_holds_is_fetched_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    with monkeypatch.context() as patched:
        patched.setattr(DiskStore, "publish", _refuse)
        with pytest.raises(StoreError):
            _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleep)
    # As a partial restore or a hand deletion would leave it
    raw = tmp_path / "space" / ACCESS_CLASS / "raw"
    raw.chmod(0o700)
    lost = next(
        fetch.content_hash
        for fetch in _ledger(tmp_path=tmp_path).read(row_type=FetchRow)
        if fetch.key == "2024"
    )
    (raw / lost).unlink()
    routes = _fixture_routes()

    finished = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    asked = f"http://prod.{LAND_REGISTRY}/pp-2024.csv"
    assert asked in routes.places()
    assert "pp-2013" not in " ".join(routes.places())
    # The same bytes again, so the version saved from them is taken up as it is
    assert _steps(tmp_path=tmp_path, run=finished.run.run) == [
        StepAction.PLAN,
        StepAction.FETCH,
        StepAction.PUBLISH,
    ]
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == GOLDEN


def test_saved_raw_from_other_fetch_code_is_fetched_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    with monkeypatch.context() as patched:
        patched.setattr(DiskStore, "publish", _refuse)
        with pytest.raises(StoreError):
            _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleep)

    def changed_fetch_code(**kwargs: object) -> CodeHashes:
        hashes = code_hashes(**kwargs)  # ty: ignore[invalid-argument-type]
        fetches = dict.fromkeys(hashes.fetches, "f" * 64)
        return hashes.model_copy(update={"fetches": fetches})

    monkeypatch.setattr(runner_module, "code_hashes", changed_fetch_code)
    routes = _fixture_routes()

    _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    asked = {f"http://prod.{LAND_REGISTRY}/pp-{key}.csv" for key in FIXTURES}
    assert asked <= set(routes.places())
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == GOLDEN


def test_only_a_version_still_pending_is_taken_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    with monkeypatch.context() as patched:
        patched.setattr(DiskStore, "publish", _refuse)
        with pytest.raises(StoreError):
            _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleep)
    ledger = _ledger(tmp_path=tmp_path)
    # No longer pending, though readers never saw it
    ledger.record_published(rows=[], versions=ledger.read(row_type=VersionRow))

    finished = _run(
        tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleep
    )

    assert _steps(tmp_path=tmp_path, run=finished.run.run) == [
        StepAction.PLAN,
        StepAction.BUILD,
        StepAction.BUILD,
        StepAction.PUBLISH,
    ]
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == GOLDEN


def test_a_publish_the_ledger_missed_is_recorded_by_the_next_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()

    def killed(*_: object, **__: object) -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patched:
        # Killed once current is swapped, before the ledger records it
        patched.setattr(Ledger, "record_published", killed)
        with pytest.raises(KeyboardInterrupt):
            _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleep)
    (killed_run,) = _ledger(tmp_path=tmp_path).read(row_type=RunRow)
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == GOLDEN
    assert _ledger(tmp_path=tmp_path).read(row_type=SnapshotEntryRow) == ()
    sleep.clock.advance(by=timedelta(hours=1))
    routes = _fixture_routes()

    finished = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert finished.results == ()
    assert routes.seen == []
    assert _manifests(tmp_path=tmp_path) == [f"{killed_run.run}.json"]
    entries = _ledger(tmp_path=tmp_path).read(row_type=SnapshotEntryRow)
    assert {entry.run for entry in entries} == {killed_run.run}
    assert {
        KeyRef(asset=entry.asset, key=entry.key): entry.content_hash
        for entry in entries
    } == _store(tmp_path=tmp_path).snapshot(at=killed_run.run)
    assert _statuses(tmp_path=tmp_path) == [VersionStatus.PUBLISHED] * len(GOLDEN)
    # Recorded once: the run after does not record it again
    _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)
    assert len(_ledger(tmp_path=tmp_path).read(row_type=SnapshotEntryRow)) == len(
        entries
    )


def test_the_snapshot_entries_hold_assets_the_graph_no_longer_declares(
    tmp_path: Path,
) -> None:
    store = _store(tmp_path=tmp_path)
    source = tmp_path / "retired.csv"
    source.write_bytes(b"synthetic\n")
    retired = KeyRef(asset="raw.example.retired", key="2020")
    store.publish(
        run=runner_module.new_run_id(started_at=sleeper().clock.now()),
        pointers={retired: store.put_raw(source=source)},
    )
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))

    output = _run(
        tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleeper()
    )

    entries = _ledger(tmp_path=tmp_path).read(row_type=SnapshotEntryRow)
    assert {entry.run for entry in entries} == {output.run.run}
    assert {entry.asset for entry in entries} == {retired.asset, RAW, SALES}


def test_a_failed_fetch_skips_what_reads_it_and_the_rest_is_published(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    routes = _routes(
        files={"2013": _served(data=FIXTURES["2013"].read_bytes()), "2024": NOT_FOUND}
    )
    sleep = sleeper()

    output = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert output.run.outcome == RunOutcome.FAILED
    failed = [result for result in output.results if isinstance(result, Failed)]
    assert [(each.asset, each.key) for each in failed] == [(RAW, "2024")]
    assert "answered 404" in failed[0].error
    skipped = [result for result in output.results if isinstance(result, Skipped)]
    assert [(each.asset, each.key) for each in skipped] == [(SALES, "2024")]
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == {
        "2013": GOLDEN["2013"]
    }
    asked = len(routes.seen)
    sleep.clock.advance(by=timedelta(days=1))

    again = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    # A failed key is tried again only once retries come, in a later step
    assert again.results == ()
    assert len(routes.seen) == asked


def test_a_download_that_does_not_build_fails_its_key_alone(tmp_path: Path) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    broken = FIXTURES["2024"].read_bytes().replace(b'"275000"', b'"lots"', 1)
    routes = _routes(
        files={
            "2013": _served(data=FIXTURES["2013"].read_bytes()),
            "2024": _served(data=broken),
        }
    )

    output = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleeper())

    assert output.run.outcome == RunOutcome.FAILED
    failed = [result for result in output.results if isinstance(result, Failed)]
    assert [(each.asset, each.key) for each in failed] == [(SALES, "2024")]
    assert "lots" in failed[0].error
    store = _store(tmp_path=tmp_path)
    assert dict(store.resolve(asset=SALES)) == {"2013": GOLDEN["2013"]}
    # The bytes are kept, as fetched, though nothing was built from them
    assert list(store.resolve(asset=RAW)) == list(FIXTURES)
    steps = _ledger(tmp_path=tmp_path).read(row_type=StepRow)
    assert [step.error is not None for step in steps].count(True) == 1


def test_a_stale_key_is_left_for_promotion(tmp_path: Path) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    routes = _fixture_routes()
    sleep = sleeper()
    first = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    upgraded = CODE.model_copy(update={"environment_hash": "f" * 64})

    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        second = run(
            settings=_settings(tmp_path=tmp_path),
            graph=graph,
            clock=sleep.clock,
            client=client,
            code=upgraded,
        )

    assert second.results == ()
    assert _manifests(tmp_path=tmp_path) == [f"{first.run.run}.json"]


def test_a_new_key_is_published_beside_those_already_published(
    tmp_path: Path,
) -> None:
    sleep = sleeper()
    routes = _fixture_routes()
    first = _run(
        tmp_path=tmp_path,
        graph=_graph(tmp_path=tmp_path, keys=("2013",)),
        routes=routes,
        sleep=sleep,
    )
    sleep.clock.advance(by=timedelta(days=1))

    second = _run(
        tmp_path=tmp_path,
        graph=_graph(tmp_path=tmp_path, keys=tuple(FIXTURES)),
        routes=routes,
        sleep=sleep,
    )

    assert list(_built(output=first)) == [(RAW, "2013"), (SALES, "2013")]
    assert list(_built(output=second)) == [(RAW, "2024"), (SALES, "2024")]
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == GOLDEN
    entries = _exported(tmp_path=tmp_path)[Table.SNAPSHOT_ENTRIES]
    assert entries.filter(pl.col("run") == second.run.run).height == len(FIXTURES) * 2


def test_a_second_run_is_refused_while_one_holds_the_lock(tmp_path: Path) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    routes = _fixture_routes()

    with write_lock(location=tmp_path / "space"), pytest.raises(LockError) as raised:
        _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleeper())

    assert "another run is writing to" in str(raised.value)
    assert routes.seen == []
    assert not (tmp_path / "space" / LEDGER).exists()


def test_what_a_killed_run_left_in_tmp_is_swept(tmp_path: Path) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    leftover = tmp_path / "space" / ACCESS_CLASS / "tmp" / "tmpkilled"
    leftover.parent.mkdir(parents=True)
    leftover.write_bytes(b"half")

    _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleeper())

    assert not leftover.exists()
    assert list(leftover.parent.iterdir()) == []


def test_a_graph_the_runner_cannot_run_is_refused_with_nothing_recorded(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    path = tmp_path / "datasets" / f"{SALES}.toml"
    text = path.read_text(encoding="utf-8")
    path.write_text(text.replace('"http_file"', '"arcgis_paged"'), encoding="utf-8")
    graph = load_graph(directory=tmp_path / "datasets")

    with pytest.raises(UnsupportedError):
        _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleeper())

    assert _ledger(tmp_path=tmp_path).read(row_type=RunRow) == ()


def test_a_run_needs_a_write_location(tmp_path: Path) -> None:
    sleep = sleeper()

    with (
        HttpClient(
            transport=mock_transport(routes=Routes(replies={})),
            policy=POLITE,
            clock=sleep.clock,
            sleep=sleep,
        ) as client,
        pytest.raises(RunError) as raised,
    ):
        run(
            settings=Settings(env=Env.DEV, path_write=None, path_read=(tmp_path,)),
            graph=_graph(tmp_path=tmp_path, keys=tuple(FIXTURES)),
            clock=sleep.clock,
            client=client,
            code=CODE,
        )

    assert "a run writes, so it needs FRYER_PATH_WRITE" in str(raised.value)


def _run_as(*, tmp_path: Path, env: Env, code: Code) -> RunOutput:
    sleep = sleeper()
    with HttpClient(
        transport=mock_transport(routes=_fixture_routes()),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return run(
            settings=Settings(env=env, path_write=tmp_path / "space", path_read=()),
            graph=_graph(tmp_path=tmp_path, keys=("2013",)),
            clock=sleep.clock,
            client=client,
            code=code,
        )


def test_a_production_run_refuses_uncommitted_code(tmp_path: Path) -> None:
    dirty = CODE.model_copy(update={"git_dirty": True})

    with pytest.raises(RunError) as raised:
        _run_as(tmp_path=tmp_path, env=Env.PROD, code=dirty)

    assert "built from committed code only" in str(raised.value)
    assert not (tmp_path / "space").exists()


@pytest.mark.parametrize("env", [Env.TEST, Env.DEV])
def test_other_spaces_record_that_the_code_was_uncommitted(
    tmp_path: Path, env: Env
) -> None:
    dirty = CODE.model_copy(update={"git_dirty": True})

    output = _run_as(tmp_path=tmp_path, env=env, code=dirty)

    assert output.run.git_dirty

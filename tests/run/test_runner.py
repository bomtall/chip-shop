from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.core.graph import Graph, load_graph
from fryer.core.ids import ContentHash
from fryer.core.keys import expected_keys
from fryer.core.settings import Env, Settings
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.run import build as build_module
from fryer.run import runner as runner_module
from fryer.run.awaiting import current_data_ids
from fryer.run.budget import Budget, Plan
from fryer.run.code import Code, CodeHashes, UnsupportedError, code_hashes
from fryer.run.comparison import Comparison, comparisons, described
from fryer.run.judge import StoredProfiles
from fryer.run.key_filter import EVERY_KEY, KeyFilter
from fryer.run.lock import LockError, write_lock
from fryer.run.output import Built, Failed, Held, KeyState, RunOutput, Skipped
from fryer.run.planner import Holdings, plan
from fryer.run.retries import RETRIES, alerted
from fryer.run.runner import LEDGER, RunError, blocked, run
from fryer.run.status import status
from fryer.store.disk import DiskStore
from fryer.store.exported import exported as read_exported
from fryer.store.interface import KeyRef, StoreError
from fryer.store.ledger import Ledger
from fryer.store.ledger_export import (
    CheckRow,
    FetchRow,
    InputRow,
    ProbeOutcome,
    ProbeRow,
    ProfileRow,
    RunOutcome,
    RunRow,
    SnapshotEntryRow,
    StepAction,
    StepOutcome,
    StepRow,
    Table,
    VersionRow,
    VersionStatus,
    WaiverRow,
    current_export,
    scan_export,
)
from fryer.store.lookup import ACCESS_CLASS, scan_locations
from fryer.store.manifests import MANIFESTS
from fryer.validate.profile import ProfileError
from fryer.validate.profile_rows import profile_of
from fryer.validate.profiler import profile_data
from fryer.validate.validator import Baseline, Subject, ValidatorName
from fryer.validate.waiver import Waiver
from tests.examples.golden import DATASETS, fixtures, read_golden
from tests.fetch.local import (
    CSV,
    NOT_FOUND,
    ROBOTS,
    START,
    Reply,
    Routes,
    Sleeper,
    mock_transport,
    sleeper,
)
from tests.run.goldens import UNDECLARED
from tests.run.headroom import HEADROOM, PLENTY
from tests.run.test_quarantine import ERROR_PAGE

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.core.clock import Clock
    from fryer.core.declaration import AssetName, ProofLevel
    from fryer.core.ids import RunId
    from fryer.core.keys import ExpectedKey
    from fryer.store.ledger_export import Row

SALES = "land_registry.price_paid"
RAW = f"raw.{SALES}"
LAND_REGISTRY = "publicdata.landregistry.gov.uk.s3-website-eu-west-1.amazonaws.com"
FIXTURES = fixtures(asset=SALES)
GOLDEN = read_golden(asset=SALES).content
# The declaration lists every year since 1995; a run on the fixture expects
# only the years the fixture holds, so its keys are given as static values.
# Nothing else changes, and the keys are no part of what a key's rows are
RANGE = 'kind = "range"\nstep = "year"\nstart = "1995"\n'
# The steps of a table key that is built and judged
JUDGED_BUILD = (StepAction.BUILD, StepAction.PROFILE, StepAction.VALIDATE)
CODE = Code(
    source=Path(__file__).parents[2] / "src",
    environment_hash="e" * 64,
    git_sha="0" * 40,
    git_dirty=False,
    image_digest=None,
)
# A backfill of the older year alone, so the newer is missing after it
ONLY_2013 = KeyFilter(assets=frozenset({SALES}), first="2013", last="2013")
# Room for every key of the fixture, so only the test of a budget is cut
ROOMY = Budget(keys=100, bytes=10**9, duration=timedelta(hours=1), spend_gbp=0.0)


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
    return Settings(
        env=Env.DEV,
        path_write=tmp_path / "space",
        path_read=(),
        min_free_bytes=HEADROOM,
    )


def _run(*, tmp_path: Path, graph: Graph, routes: Routes, sleep: Sleeper) -> RunOutput:
    return _run_waived(
        tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep, waivers=()
    )


def _run_waived(
    *,
    tmp_path: Path,
    graph: Graph,
    routes: Routes,
    sleep: Sleeper,
    waivers: Sequence[Waiver],
) -> RunOutput:
    return _run_asked(
        tmp_path=tmp_path,
        graph=graph,
        routes=routes,
        sleep=sleep,
        waivers=waivers,
        asked=EVERY_KEY,
    )


def _run_asked(  # noqa: PLR0913 - what run takes, but the settings
    *,
    tmp_path: Path,
    graph: Graph,
    routes: Routes,
    sleep: Sleeper,
    waivers: Sequence[Waiver],
    asked: KeyFilter,
) -> RunOutput:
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
            budget=ROOMY,
            waivers=waivers,
            asked=asked,
            goldens=UNDECLARED,
            free_space=PLENTY,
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
        changed={},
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
    # Each raw key is only asked after, at both hops, and found the same size
    assert [
        (seen.method, seen.at.rpartition("/")[2])
        for seen in routes.seen[asked:]
        if not seen.at.endswith(ROBOTS)
    ] == [("HEAD", "pp-2013.csv")] * 2 + [("HEAD", "pp-2024.csv")] * 2
    assert _manifests(tmp_path=tmp_path) == [f"{first.run.run}.json"]
    assert dict(store.resolve(asset=SALES)) == GOLDEN
    exported = _exported(tmp_path=tmp_path)
    assert exported[Table.RUNS]["run"].to_list() == [first.run.run, second.run.run]
    steps = exported[Table.STEPS].filter(pl.col("run") == second.run.run)
    assert steps["action"].to_list() == [StepAction.PROBE, StepAction.PLAN]
    # Left alone because every key is current, not for any other state
    assert _states(tmp_path=tmp_path, graph=graph, clock=sleep.clock) == {
        KeyState.CURRENT
    }


def test_a_run_works_only_what_its_budget_takes(tmp_path: Path) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    # Two keys: the newest raw key, and the table key that reads it
    two = ROOMY.model_copy(update={"keys": 2})

    with HttpClient(
        transport=mock_transport(routes=_fixture_routes()),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        cut = run(
            settings=_settings(tmp_path=tmp_path),
            graph=graph,
            clock=sleep.clock,
            client=client,
            code=CODE,
            budget=two,
            waivers=(),
            asked=EVERY_KEY,
            goldens=UNDECLARED,
            free_space=PLENTY,
        )

    assert list(_built(output=cut)) == [(RAW, "2024"), (SALES, "2024")]
    assert list(_store(tmp_path=tmp_path).resolve(asset=SALES)) == ["2024"]


def test_what_is_saved_as_each_step_finishes(tmp_path: Path) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()

    output = _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleep)

    steps = _ledger(tmp_path=tmp_path).read(row_type=StepRow)
    assert [(step.action, step.asset, step.key) for step in steps] == [
        (StepAction.PLAN, None, None),
        (StepAction.FETCH, RAW, "2024"),
        (StepAction.VALIDATE, RAW, "2024"),
        (StepAction.FETCH, RAW, "2013"),
        (StepAction.VALIDATE, RAW, "2013"),
        (StepAction.BUILD, SALES, "2024"),
        (StepAction.PROFILE, SALES, "2024"),
        (StepAction.VALIDATE, SALES, "2024"),
        (StepAction.BUILD, SALES, "2013"),
        (StepAction.PROFILE, SALES, "2013"),
        (StepAction.VALIDATE, SALES, "2013"),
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
        *JUDGED_BUILD,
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
        StepAction.VALIDATE,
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
        *JUDGED_BUILD,
        *JUDGED_BUILD,
        StepAction.PUBLISH,
    ]
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == GOLDEN
    # The same content built again is judged again, but profiled in the ledger once
    profiled = _ledger(tmp_path=tmp_path).read(row_type=ProfileRow)
    per_content = Counter(
        (row.content_hash, row.column_name, row.statistic, row.category)
        for row in profiled
    )
    assert set(per_content.values()) == {1}
    assert {row.content_hash for row in profiled} == set(GOLDEN.values())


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
    # Raw readers see is only asked after, and found unchanged
    assert routes.downloads() == []
    assert _manifests(tmp_path=tmp_path) == [f"{killed_run.run}.json"]
    entries = _ledger(tmp_path=tmp_path).read(row_type=SnapshotEntryRow)
    assert {entry.run for entry in entries} == {killed_run.run}
    assert {KeyRef.of(item=entry): entry.content_hash for entry in entries} == _store(
        tmp_path=tmp_path
    ).snapshot(at=killed_run.run)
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
    fetched = len(routes.downloads())
    sleep.clock.advance(by=timedelta(minutes=30))

    waited = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    # Within its backoff it is left alone, and so is what reads it, but it is
    # still failed, which the run says
    assert waited.results == ()
    assert waited.run.outcome == RunOutcome.FAILED
    assert len(routes.downloads()) == fetched
    sleep.clock.advance(by=timedelta(days=1))

    again = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    # Tried again, and failing again still skips only what reads it
    assert [(type(each), each.asset, each.key) for each in again.results] == [
        (Failed, RAW, "2024"),
        (Skipped, SALES, "2024"),
    ]
    assert again.run.outcome == RunOutcome.FAILED
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == {
        "2013": GOLDEN["2013"]
    }


def test_a_key_whose_input_readers_will_not_see_is_never_built(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    routes = _routes(
        files={"2013": _served(data=FIXTURES["2013"].read_bytes()), "2024": NOT_FOUND}
    )
    sleep = sleeper()
    _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)
    planned = runner_module.next_plan

    def taking_what_reads_it(  # noqa: PLR0913 - as next_plan takes them
        *,
        planned_at: datetime,
        expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
        hashes: CodeHashes,
        holdings: Holdings,
        changed: Mapping[KeyRef, str],
        budget: Budget,
        asked: KeyFilter,
        proofs: Mapping[AssetName, ProofLevel],
    ) -> Plan:
        made = planned(
            planned_at=planned_at,
            expected=expected,
            hashes=hashes,
            holdings=holdings,
            changed=changed,
            budget=budget,
            asked=asked,
            proofs=proofs,
        )
        return made.model_copy(
            update={"taken": (*made.taken, KeyRef(asset=SALES, key="2024"))}
        )

    # The plan leaves what reads a key no one sees; a plan that did not, as for
    # an input whose version waits for the rest of its asset, still builds
    # nothing from what is not there
    monkeypatch.setattr(runner_module, "next_plan", taking_what_reads_it)
    output = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert output.results == ()
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == {
        "2013": GOLDEN["2013"]
    }


def test_a_failed_key_that_gets_through_is_published_with_what_reads_it(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    down = _routes(
        files={"2013": _served(data=FIXTURES["2013"].read_bytes()), "2024": NOT_FOUND}
    )
    sleep = sleeper()
    _run(tmp_path=tmp_path, graph=graph, routes=down, sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))

    again = _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleep)

    assert list(_built(output=again)) == [(RAW, "2024"), (SALES, "2024")]
    assert again.run.outcome == RunOutcome.SUCCEEDED
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == GOLDEN


def test_a_key_failing_run_after_run_is_alerted_on_from_its_third_attempt(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=("2024",))
    routes = _routes(files={"2024": NOT_FOUND})
    sleep = sleeper()
    alerts: list[list[int]] = []
    for _ in range(RETRIES.alert_after):
        output = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)
        steps = _ledger(tmp_path=tmp_path).read(row_type=StepRow)
        found = alerted(run=output.run.run, steps=steps, retries=RETRIES)
        alerts.append([each.attempts for each in found])
        sleep.clock.advance(by=timedelta(days=1))

    assert alerts == [[], [], [RETRIES.alert_after]]
    (streak,) = alerted(run=output.run.run, steps=steps, retries=RETRIES)
    assert (streak.asset, streak.key, streak.last.action) == (
        RAW,
        "2024",
        StepAction.FETCH,
    )


def test_a_failed_key_readers_see_is_rebuilt_unpublished_after_its_backoff(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    routes = _fixture_routes()
    sleep = sleeper()
    first = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    # A later rebuild of a key already published, under new code, that failed
    failed = StepRow(
        run=runner_module.new_run_id(started_at=sleep.clock.now()),
        action=StepAction.BUILD,
        asset=SALES,
        key="2013",
        started_at=sleep.clock.now(),
        ended_at=sleep.clock.now(),
        bytes_written=0,
        spend_gbp=0.0,
        outcome=StepOutcome.FAILED,
        error="synthetic error",
        proof_kind=None,
        proof_keys=None,
    )
    _ledger(tmp_path=tmp_path).record(rows=[failed])
    sleep.clock.advance(by=timedelta(minutes=30))
    upgraded = CODE.model_copy(update={"environment_hash": "f" * 64})

    waited = _run_coded(tmp_path=tmp_path, graph=graph, sleep=sleep, code=upgraded)

    # Within its backoff it is left alone, and the stale key beside it is not
    assert list(_built(output=waited)) == [(SALES, "2024")]
    assert waited.run.outcome == RunOutcome.FAILED
    sleep.clock.advance(by=timedelta(days=1))

    again = _run_coded(tmp_path=tmp_path, graph=graph, sleep=sleep, code=upgraded)

    assert list(_built(output=again)) == [(SALES, "2013")]
    assert again.run.outcome == RunOutcome.SUCCEEDED
    # Readers keep what they saw, as promotion has yet to decide
    assert _manifests(tmp_path=tmp_path) == [f"{first.run.run}.json"]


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


def _run_coded(
    *, tmp_path: Path, graph: Graph, sleep: Sleeper, code: Code
) -> RunOutput:
    with HttpClient(
        transport=mock_transport(routes=_fixture_routes()),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return run(
            settings=_settings(tmp_path=tmp_path),
            graph=graph,
            clock=sleep.clock,
            client=client,
            code=code,
            budget=ROOMY,
            waivers=(),
            asked=EVERY_KEY,
            goldens=UNDECLARED,
            free_space=PLENTY,
        )


def _relabelled(*, tmp_path: Path, bounds: str) -> Graph:
    # The same declaration with one map's labels changed, a change of config
    # that changes every key's rows, and the price's bounds, which change none
    folder = tmp_path / "relabelled"
    folder.mkdir()
    text = (tmp_path / "datasets" / f"{SALES}.toml").read_text(encoding="utf-8")
    changed = text.replace('Y = "new"', 'Y = "new_build"').replace(
        "bounds = { median = [20_000, 2_000_000] }", bounds
    )
    assert changed.count("new_build") == 1
    (folder / f"{SALES}.toml").write_text(changed, encoding="utf-8")
    return load_graph(directory=folder)


def _compared(
    *, tmp_path: Path, graph: Graph, code: Code, clock: Clock
) -> tuple[Comparison, ...]:
    # As promotion will ask, of the graph and code the last run used
    ledger = _ledger(tmp_path=tmp_path)
    profiles = StoredProfiles()
    profiles.add(rows=ledger.read(row_type=ProfileRow))
    snapshot = _store(tmp_path=tmp_path).snapshot(at=None)
    expected = expected_keys(graph=graph, clock=clock, discovered={})
    return comparisons(
        versions=ledger.read(row_type=VersionRow),
        inputs=ledger.read(row_type=InputRow),
        snapshot=snapshot,
        current=current_data_ids(
            expected=expected,
            hashes=code_hashes(graph=graph, code=code, assets=expected).tables,
            snapshot=snapshot,
        ),
        profiles=profiles,
    )


KEPT_BOUNDS = "bounds = { median = [20_000, 2_000_000] }"


def test_a_stale_key_is_rebuilt_unpublished_and_readers_see_no_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    first = _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    location = tmp_path / "space"
    seen: list[dict[str, list[object]]] = []
    build_key = build_module.build_key

    def watched(**kwargs: object) -> object:
        # What readers see while a key is rebuilt, before and after the build
        seen.append(_read(location=location))
        built = build_key(**kwargs)  # ty: ignore[invalid-argument-type]
        seen.append(_read(location=location))
        return built

    monkeypatch.setattr(runner_module, "build_key", watched)
    before = _read(location=location)

    relabelled = _relabelled(tmp_path=tmp_path, bounds=KEPT_BOUNDS)
    second = _run(
        tmp_path=tmp_path, graph=relabelled, routes=_fixture_routes(), sleep=sleep
    )

    assert second.run.outcome == RunOutcome.SUCCEEDED
    rebuilt = _built(output=second)
    assert list(rebuilt) == [(SALES, "2024"), (SALES, "2013")]
    assert all(rebuilt[SALES, key] != GOLDEN[key] for key in FIXTURES)
    assert seen == [before] * 4
    assert _read(location=location) == before
    assert _manifests(tmp_path=tmp_path) == [f"{first.run.run}.json"]
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == GOLDEN
    # Recorded as soon as it is judged, and published by nothing in the run
    assert _steps(tmp_path=tmp_path, run=second.run.run) == [
        StepAction.PROBE,
        StepAction.PLAN,
        *JUDGED_BUILD,
        *JUDGED_BUILD,
    ]
    assert _statuses(tmp_path=tmp_path) == [
        *[VersionStatus.PUBLISHED] * len(FIXTURES),
        *[VersionStatus.PENDING] * len(FIXTURES),
    ]
    compared = _compared(
        tmp_path=tmp_path, graph=relabelled, code=CODE, clock=sleep.clock
    )
    assert [(each.key, each.published, each.rebuilt) for each in compared] == [
        (key, GOLDEN[key], rebuilt[SALES, key]) for key in ("2024", "2013")
    ]
    assert {described(comparison=each) for each in compared} == {
        "as many rows; old_new: changed"
    }
    assert all(each.same_inputs for each in compared)
    sleep.clock.advance(by=timedelta(days=1))

    third = _run(
        tmp_path=tmp_path,
        graph=load_graph(directory=tmp_path / "relabelled"),
        routes=_fixture_routes(),
        sleep=sleep,
    )

    # Rebuilt once: each now waits for promotion, as readers keep what they see
    assert third.results == ()
    assert _manifests(tmp_path=tmp_path) == [f"{first.run.run}.json"]


def _read(*, location: Path) -> dict[str, list[object]]:
    # As fryer.read reads it, every published row of the asset
    frame = scan_locations(locations=[location], asset=SALES, at=None)
    return frame.sort("id_transaction").collect().to_dict(as_series=False)


def test_a_rebuild_to_the_same_content_is_compared_as_identical(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    first = _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    upgraded = CODE.model_copy(update={"environment_hash": "f" * 64})

    second = _run_coded(tmp_path=tmp_path, graph=graph, sleep=sleep, code=upgraded)

    assert _built(output=second) == {(SALES, key): GOLDEN[key] for key in GOLDEN}
    assert _manifests(tmp_path=tmp_path) == [f"{first.run.run}.json"]
    compared = _compared(
        tmp_path=tmp_path, graph=graph, code=upgraded, clock=sleep.clock
    )
    assert [each.identical() for each in compared] == [True] * len(FIXTURES)
    assert {described(comparison=each) for each in compared} == {"the same content"}


def test_a_rebuild_a_waiver_releases_still_waits_for_promotion(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    first = _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    # Bounds no median meets, so every rebuilt key is held
    relabelled = _relabelled(tmp_path=tmp_path, bounds="bounds = { median = [1, 2] }")

    second = _run(
        tmp_path=tmp_path, graph=relabelled, routes=_fixture_routes(), sleep=sleep
    )

    held = _held(output=second)
    assert [each.key for each in held] == ["2024", "2013"]
    sleep.clock.advance(by=timedelta(minutes=30))

    third = _run_waived(
        tmp_path=tmp_path,
        graph=relabelled,
        routes=_fixture_routes(),
        sleep=sleep,
        waivers=[_waiver(held=each) for each in held],
    )

    # Released with no rebuild, but a waiver excuses checks, not a change
    assert _built(output=third) == {
        (SALES, each.key): each.content_hash for each in held
    }
    assert _manifests(tmp_path=tmp_path) == [f"{first.run.run}.json"]
    compared = _compared(
        tmp_path=tmp_path, graph=relabelled, code=CODE, clock=sleep.clock
    )
    assert {each.rebuilt for each in compared} == {each.content_hash for each in held}


def test_a_rebuild_superseded_by_a_later_change_is_no_longer_compared(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    relabelled = _relabelled(tmp_path=tmp_path, bounds=KEPT_BOUNDS)
    second = _run(
        tmp_path=tmp_path, graph=relabelled, routes=_fixture_routes(), sleep=sleep
    )
    sleep.clock.advance(by=timedelta(days=1))
    upgraded = CODE.model_copy(update={"environment_hash": "f" * 64})

    third = _run_coded(tmp_path=tmp_path, graph=relabelled, sleep=sleep, code=upgraded)

    # The second run's rebuilds stay pending, but under data ids the keys no
    # longer have, so only the third's wait for promotion
    assert _statuses(tmp_path=tmp_path) == [
        *[VersionStatus.PUBLISHED] * len(FIXTURES),
        *[VersionStatus.PENDING] * len(FIXTURES) * 2,
    ]
    compared = _compared(
        tmp_path=tmp_path, graph=relabelled, code=upgraded, clock=sleep.clock
    )
    assert [(each.key, each.run) for each in compared] == [
        (key, third.run.run) for key in ("2024", "2013")
    ]
    assert second.run.run != third.run.run


def test_a_new_key_of_an_asset_whose_logic_changed_waits_for_the_rest(
    tmp_path: Path,
) -> None:
    sleep = sleeper()
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    first = _run_asked(
        tmp_path=tmp_path,
        graph=graph,
        routes=_fixture_routes(),
        sleep=sleep,
        waivers=(),
        asked=ONLY_2013,
    )
    sleep.clock.advance(by=timedelta(days=1))
    location = tmp_path / "space"
    before = _read(location=location)

    second = _run(
        tmp_path=tmp_path,
        graph=_relabelled(tmp_path=tmp_path, bounds=KEPT_BOUNDS),
        routes=_fixture_routes(),
        sleep=sleep,
    )

    # Built with the new logic beside 2013 rebuilt, and like it unpublished, so
    # readers never see the asset part old logic and part new
    assert list(_built(output=second)) == [
        (RAW, "2024"),
        (SALES, "2013"),
        (SALES, "2024"),
    ]
    assert _read(location=location) == before
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == {
        "2013": GOLDEN["2013"]
    }
    # Raw is no logic of the asset's, so readers see the new key's
    assert _manifests(tmp_path=tmp_path) == [
        f"{first.run.run}.json",
        f"{second.run.run}.json",
    ]
    assert _statuses(tmp_path=tmp_path)[-2:] == [VersionStatus.PENDING] * 2
    sleep.clock.advance(by=timedelta(days=1))

    third = _run(
        tmp_path=tmp_path,
        graph=load_graph(directory=tmp_path / "relabelled"),
        routes=_fixture_routes(),
        sleep=sleep,
    )

    # Built once: both wait for promotion to move the asset
    assert third.results == ()
    assert _read(location=location) == before


def test_a_new_key_withheld_is_published_once_its_asset_rebuilt_the_same(
    tmp_path: Path,
) -> None:
    sleep = sleeper()
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    _run_asked(
        tmp_path=tmp_path,
        graph=graph,
        routes=_fixture_routes(),
        sleep=sleep,
        waivers=(),
        asked=ONLY_2013,
    )
    sleep.clock.advance(by=timedelta(days=1))
    upgraded = CODE.model_copy(update={"environment_hash": "f" * 64})
    second = _run_coded(tmp_path=tmp_path, graph=graph, sleep=sleep, code=upgraded)
    # A new environment and a new key the same night: 2013 comes out of its
    # rebuild as readers see it, and 2024, built beside it, is withheld
    assert _built(output=second)[SALES, "2013"] == GOLDEN["2013"]
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == {
        "2013": GOLDEN["2013"]
    }
    sleep.clock.advance(by=timedelta(days=1))

    third = _run_coded(tmp_path=tmp_path, graph=graph, sleep=sleep, code=upgraded)

    # Nothing of the asset differs, so nothing is left to move with 2024: it
    # is published as it was built, with no build again
    assert _built(output=third) == {(SALES, "2024"): GOLDEN["2024"]}
    assert StepAction.BUILD not in _steps(tmp_path=tmp_path, run=third.run.run)
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == GOLDEN


def test_new_data_for_a_key_of_an_asset_whose_logic_changed_is_rebuilt_unpublished(
    tmp_path: Path,
) -> None:
    sleep = sleeper()
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    # Without the label the relabelling changes, so 2013's rows stay the same
    unlabelled = FIXTURES["2013"].read_bytes().replace(b'"Y"', b'"N"')
    first = _run(
        tmp_path=tmp_path,
        graph=graph,
        routes=_with_2013(data=unlabelled, etag='"v1"'),
        sleep=sleep,
    )
    sleep.clock.advance(by=timedelta(days=1))
    relabelled = _relabelled(tmp_path=tmp_path, bounds=KEPT_BOUNDS)
    second = _run(
        tmp_path=tmp_path,
        graph=relabelled,
        routes=_with_2013(data=unlabelled, etag='"v1"'),
        sleep=sleep,
    )
    seen = dict(_store(tmp_path=tmp_path).resolve(asset=SALES))
    assert _built(output=second)[SALES, "2013"] == seen["2013"]
    assert _built(output=second)[SALES, "2024"] != seen["2024"]
    sleep.clock.advance(by=timedelta(days=1))
    moved = unlabelled.replace(b'"185000"', b'"185001"', 1)

    third = _run(
        tmp_path=tmp_path,
        graph=relabelled,
        routes=_with_2013(data=moved, etag='"v2"'),
        sleep=sleep,
    )

    # 2013 rebuilt to the same content was built by today's config, but 2024
    # waits for promotion, so new data for 2013 is no refresh: built by the
    # new config it would be new logic beside the old
    assert (SALES, "2013") in _built(output=third)
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == seen
    assert _manifests(tmp_path=tmp_path)[-1] == f"{third.run.run}.json"
    assert first.run.run != third.run.run


def test_a_new_key_is_published_beside_those_already_published(
    tmp_path: Path,
) -> None:
    sleep = sleeper()
    routes = _fixture_routes()
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    first = _run_asked(
        tmp_path=tmp_path,
        graph=graph,
        routes=routes,
        sleep=sleep,
        waivers=(),
        asked=ONLY_2013,
    )
    sleep.clock.advance(by=timedelta(days=1))

    second = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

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
    path.write_text(text.replace('"http_file"', '"feed"'), encoding="utf-8")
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
            settings=Settings(
                env=Env.DEV,
                path_write=None,
                path_read=(tmp_path,),
                min_free_bytes=HEADROOM,
            ),
            graph=_graph(tmp_path=tmp_path, keys=tuple(FIXTURES)),
            clock=sleep.clock,
            client=client,
            code=CODE,
            budget=ROOMY,
            waivers=(),
            asked=EVERY_KEY,
            goldens=UNDECLARED,
            free_space=PLENTY,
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
            settings=Settings(
                env=env,
                path_write=tmp_path / "space",
                path_read=(),
                min_free_bytes=HEADROOM,
            ),
            graph=_graph(tmp_path=tmp_path, keys=("2013",)),
            clock=sleep.clock,
            client=client,
            code=code,
            budget=ROOMY,
            waivers=(),
            asked=EVERY_KEY,
            goldens=UNDECLARED,
            free_space=PLENTY,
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


def _held(*, output: RunOutput) -> list[Held]:
    return [result for result in output.results if isinstance(result, Held)]


def _skipped(*, output: RunOutput) -> list[tuple[str, str]]:
    return [
        (result.asset, result.key)
        for result in output.results
        if isinstance(result, Skipped)
    ]


def _with_2013(*, data: bytes, etag: str) -> Routes:
    return _routes(
        files={
            "2013": _tagged(data=data, etag=etag),
            "2024": _tagged(data=FIXTURES["2024"].read_bytes(), etag='"v1"'),
        }
    )


def _with_2024(*, data: bytes) -> Routes:
    return _routes(
        files={
            "2013": _served(data=FIXTURES["2013"].read_bytes()),
            "2024": _served(data=data),
        }
    )


def test_a_key_that_fails_a_validator_is_held_and_left_unpublished(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    # Builds, as a whole number, but no price is below nothing
    refund = FIXTURES["2024"].read_bytes().replace(b'"275000"', b'"-5"', 1)
    sleep = sleeper()

    output = _run(
        tmp_path=tmp_path, graph=graph, routes=_with_2024(data=refund), sleep=sleep
    )

    assert output.run.outcome == RunOutcome.HELD
    (held,) = _held(output=output)
    assert (held.asset, held.key) == (SALES, "2024")
    assert [(check.validator, check.column_name) for check in held.failed_checks] == [
        (ValidatorName.VALUE_RANGE, "price")
    ]
    assert held.failed_checks[0].measured is not None
    assert "-5" in held.failed_checks[0].measured
    store = _store(tmp_path=tmp_path)
    # Readers see the key that passed, and the raw both were built from
    assert dict(store.resolve(asset=SALES)) == {"2013": GOLDEN["2013"]}
    assert list(store.resolve(asset=RAW)) == list(FIXTURES)
    # Kept, unpublished, so it can be inspected
    assert store.holds(content=held.content_hash)
    ledger = _ledger(tmp_path=tmp_path)
    versions = {
        version.key: version.status for version in ledger.read(row_type=VersionRow)
    }
    assert versions == {"2024": VersionStatus.HELD, "2013": VersionStatus.PUBLISHED}
    judged = [
        step
        for step in ledger.read(row_type=StepRow)
        if step.action == StepAction.VALIDATE and step.asset == SALES
    ]
    assert [(step.key, step.outcome) for step in judged] == [
        ("2024", StepOutcome.HELD),
        ("2013", StepOutcome.SUCCEEDED),
    ]
    checks = [
        check
        for check in ledger.read(row_type=CheckRow)
        if check.content_hash == held.content_hash
    ]
    assert [check for check in checks if not check.passed] == [
        CheckRow(
            run=output.run.run,
            asset=SALES,
            key="2024",
            content_hash=held.content_hash,
            **held.failed_checks[0].model_dump(),
        )
    ]
    assert len(checks) > 1
    profiled = ledger.read(row_type=ProfileRow)
    sleep.clock.advance(by=timedelta(minutes=30))

    waited = _run(
        tmp_path=tmp_path, graph=graph, routes=_with_2024(data=refund), sleep=sleep
    )

    # Left alone within its backoff, and still held, which the run says
    assert waited.results == ()
    assert waited.run.outcome == RunOutcome.HELD
    sleep.clock.advance(by=timedelta(days=1))

    again = _run(
        tmp_path=tmp_path, graph=graph, routes=_with_2024(data=refund), sleep=sleep
    )

    # Failed, as held, so built again once its backoff has passed, and held
    # again as the same content, whose profile is kept only once
    assert [
        (each.asset, each.key, each.content_hash) for each in _held(output=again)
    ] == [(SALES, "2024", held.content_hash)]
    assert again.run.outcome == RunOutcome.HELD
    assert ledger.read(row_type=ProfileRow) == profiled
    assert _states(tmp_path=tmp_path, graph=graph, clock=sleep.clock) == {
        KeyState.CURRENT,
        KeyState.FAILED,
    }


def test_a_key_is_profiled_and_judged_as_stored(tmp_path: Path) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()

    output = _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleep)

    ledger = _ledger(tmp_path=tmp_path)
    profiled = ledger.read(row_type=ProfileRow)
    store = _store(tmp_path=tmp_path)
    for content in GOLDEN.values():
        rows = [row for row in profiled if row.content_hash == content]
        assert profile_of(rows=rows) == profile_data(
            data=store.scan_object(content=ContentHash(content)),
            identifiers=frozenset(),
        )
    checks = ledger.read(row_type=CheckRow)
    assert {check.run for check in checks} == {output.run.run}
    assert {(check.asset, check.key) for check in checks} == {
        (asset, key) for asset in (RAW, SALES) for key in FIXTURES
    }
    assert all(check.passed for check in checks)


def _watch_judging(*, monkeypatch: pytest.MonkeyPatch) -> list[Subject]:
    # Every subject a run judges, in the order judged
    subjects: list[Subject] = []
    judge_key = runner_module.judge_key

    def watched(**kwargs: object) -> object:
        subject = kwargs["subject"]
        assert isinstance(subject, Subject)
        subjects.append(subject)
        return judge_key(**kwargs)  # ty: ignore[invalid-argument-type]

    monkeypatch.setattr(runner_module, "judge_key", watched)
    return subjects


def test_a_key_is_compared_with_the_keys_readers_will_see(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    subjects = _watch_judging(monkeypatch=monkeypatch)

    _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleeper())

    newest, oldest = subjects
    assert (newest.key, oldest.key) == ("2024", "2013")
    # Nothing was published under either, and 2024 passed before 2013 was judged
    assert newest.baseline == Baseline(previous=None, neighbours=())
    assert oldest.baseline == Baseline(previous=None, neighbours=(newest.profile,))
    judged = {
        step.key: step.started_at
        for step in _ledger(tmp_path=tmp_path).read(row_type=StepRow)
        if step.action == StepAction.VALIDATE and step.asset == SALES
    }
    # Kept as its step's start, so re-judging from the profile judges it then
    assert judged == {subject.key: subject.judged_at for subject in subjects}


def test_a_held_key_is_no_neighbour(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    refund = FIXTURES["2024"].read_bytes().replace(b'"275000"', b'"-5"', 1)
    subjects = _watch_judging(monkeypatch=monkeypatch)

    _run(
        tmp_path=tmp_path, graph=graph, routes=_with_2024(data=refund), sleep=sleeper()
    )

    assert [subject.baseline.neighbours for subject in subjects] == [(), ()]


def test_a_quarantined_download_is_held_and_what_reads_it_skipped(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()

    output = _run(
        tmp_path=tmp_path, graph=graph, routes=_with_2024(data=ERROR_PAGE), sleep=sleep
    )

    assert output.run.outcome == RunOutcome.HELD
    (held,) = _held(output=output)
    assert (held.asset, held.key) == (RAW, "2024")
    assert {check.validator for check in held.failed_checks} == {
        ValidatorName.RAW_NOT_HTML,
        ValidatorName.RAW_FIELD_COUNT,
    }
    assert _skipped(output=output) == [(SALES, "2024")]
    store = _store(tmp_path=tmp_path)
    assert dict(store.resolve(asset=RAW)) == {
        "2013": next(iter(store.resolve(asset=RAW).values()))
    }
    assert dict(store.resolve(asset=SALES)) == {"2013": GOLDEN["2013"]}
    # Kept as evidence, but neither published nor built from
    with store.open_raw(content=held.content_hash) as stream:
        assert stream.read() == ERROR_PAGE
    ledger = _ledger(tmp_path=tmp_path)
    steps = [
        (step.action, step.outcome)
        for step in ledger.read(row_type=StepRow)
        if step.key == "2024"
    ]
    assert steps == [
        (StepAction.FETCH, StepOutcome.SUCCEEDED),
        (StepAction.VALIDATE, StepOutcome.HELD),
        (StepAction.BUILD, StepOutcome.SKIPPED),
    ]
    failed = {
        check.validator for check in ledger.read(row_type=CheckRow) if not check.passed
    }
    assert failed == {ValidatorName.RAW_NOT_HTML, ValidatorName.RAW_FIELD_COUNT}
    sleep.clock.advance(by=timedelta(days=1))

    again = _run(
        tmp_path=tmp_path, graph=graph, routes=_with_2024(data=ERROR_PAGE), sleep=sleep
    )

    # Failed, as held, so fetched again once its backoff has passed, and held
    # again, with what reads it skipped
    assert [(type(each), each.asset, each.key) for each in again.results] == [
        (Held, RAW, "2024"),
        (Skipped, SALES, "2024"),
    ]


def test_a_failure_is_the_run_outcome_over_a_hold(tmp_path: Path) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    routes = _routes(files={"2013": NOT_FOUND, "2024": _served(data=ERROR_PAGE)})

    output = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleeper())

    assert [type(result) for result in output.results] == [
        Held,
        Failed,
        Skipped,
        Skipped,
    ]
    assert output.run.outcome == RunOutcome.FAILED
    assert not (tmp_path / "space" / ACCESS_CLASS / MANIFESTS).exists()


def _saved_fetch(*, tmp_path: Path, checks: tuple[bool, ...]) -> FetchRow:
    # A download an earlier run stored and recorded but never published, judged
    # by checks that passed or failed, or not judged at all
    store = _store(tmp_path=tmp_path)
    content = store.put_raw(source=FIXTURES["2024"])
    earlier = runner_module.new_run_id(started_at=START)
    fetch = FetchRow(
        run=earlier,
        asset=RAW,
        key="2024",
        url=f"http://prod.{LAND_REGISTRY}/pp-2024.csv",
        final_url=f"http://prod1.{LAND_REGISTRY}/pp-2024.csv",
        fetched_at=START,
        etag=None,
        last_modified=None,
        content_hash=content,
        bytes=store.size(content=content),
        code_hash=code_hashes(
            graph=_graph(tmp_path=tmp_path, keys=("2024",)),
            code=CODE,
            assets=(RAW,),
        ).fetches[RAW],
    )
    judged = [
        CheckRow(
            run=earlier,
            asset=RAW,
            key="2024",
            content_hash=content,
            validator=ValidatorName.RAW_NOT_EMPTY,
            column_name=None,
            passed=passed,
            measured="1 byte",
            expected="more than 0 bytes",
        )
        for passed in checks
    ]
    _ledger(tmp_path=tmp_path).record(rows=[fetch, *judged])
    return fetch


@pytest.mark.parametrize(
    ("checks", "taken_up"),
    [((True, True), True), ((True, False), False), ((), False)],
)
def test_a_saved_download_is_taken_up_only_if_it_was_judged_clear(
    tmp_path: Path, checks: tuple[bool, ...], *, taken_up: bool
) -> None:
    _saved_fetch(tmp_path=tmp_path, checks=checks)
    routes = _fixture_routes()

    output = _run(
        tmp_path=tmp_path,
        graph=_graph(tmp_path=tmp_path, keys=("2024",)),
        routes=routes,
        sleep=sleeper(),
    )

    assert (routes.seen == []) is taken_up
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == {
        "2024": GOLDEN["2024"]
    }
    assert output.run.outcome == RunOutcome.SUCCEEDED


def test_a_key_that_cannot_be_profiled_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=("2013",))

    def overflowing(**_: object) -> None:
        msg = "price has values too far apart for their moments to fit a float"
        raise ProfileError(msg)

    monkeypatch.setattr(runner_module, "profile_key", overflowing)

    output = _run(
        tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleeper()
    )

    assert output.run.outcome == RunOutcome.FAILED
    failed = [result for result in output.results if isinstance(result, Failed)]
    assert [(each.asset, each.key) for each in failed] == [(SALES, "2013")]
    assert "too far apart" in failed[0].error
    ledger = _ledger(tmp_path=tmp_path)
    steps = [
        (step.action, step.outcome)
        for step in ledger.read(row_type=StepRow)
        if step.asset == SALES
    ]
    assert steps == [
        (StepAction.BUILD, StepOutcome.SUCCEEDED),
        (StepAction.PROFILE, StepOutcome.FAILED),
    ]
    # Never judged, so never taken up as if it had passed
    assert ledger.read(row_type=VersionRow) == ()
    assert ledger.read(row_type=ProfileRow) == ()


def test_a_key_the_graph_no_longer_expects_is_no_failure_of_the_run(
    tmp_path: Path,
) -> None:
    routes = _routes(
        files={"2013": _served(data=FIXTURES["2013"].read_bytes()), "2024": NOT_FOUND}
    )
    sleep = sleeper()
    _run(
        tmp_path=tmp_path,
        graph=_graph(tmp_path=tmp_path, keys=tuple(FIXTURES)),
        routes=routes,
        sleep=sleep,
    )

    output = _run(
        tmp_path=tmp_path,
        graph=_graph(tmp_path=tmp_path, keys=("2013",)),
        routes=routes,
        sleep=sleep,
    )

    assert output.run.outcome == RunOutcome.SUCCEEDED


def test_what_reads_a_key_not_there_this_run_is_skipped_at_any_depth() -> None:
    # A raw key that failed, the table skipped for it, and what reads that table
    raw, table, reader = (
        KeyRef(asset=asset, key="2024") for asset in (RAW, SALES, "example.reader")
    )
    outcomes = {
        raw: StepOutcome.FAILED,
        table: StepOutcome.SKIPPED,
        reader: StepOutcome.HELD,
    }

    assert [blocked(inputs=[each], outcomes=outcomes) for each in outcomes] == [
        True,
        True,
        True,
    ]
    assert not blocked(inputs=[raw], outcomes={raw: StepOutcome.SUCCEEDED})
    # Left alone this run, which leaves what reads it alone, not skipped
    assert not blocked(inputs=[raw], outcomes={})


def test_a_key_judged_against_an_unreadable_profile_fails_alone(
    tmp_path: Path,
) -> None:
    sleep = sleeper()
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    _run_asked(
        tmp_path=tmp_path,
        graph=graph,
        routes=_fixture_routes(),
        sleep=sleep,
        waivers=(),
        asked=ONLY_2013,
    )
    # As a newer fryer might have stored it, with a statistic this one lacks
    later = ProfileRow(
        content_hash=ContentHash(GOLDEN["2013"]),
        column_name="price",
        statistic="a_statistic_added_later",
        category=None,
        value=1.0,
    )
    _ledger(tmp_path=tmp_path).record(rows=[later])

    output = _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleep)

    assert output.run.outcome == RunOutcome.FAILED
    failed = [result for result in output.results if isinstance(result, Failed)]
    assert [(each.asset, each.key) for each in failed] == [(SALES, "2024")]
    assert "a_statistic_added_later" in failed[0].error
    # The run ends, and the rest of what it made is published
    assert output.run.ended_at is not None
    store = _store(tmp_path=tmp_path)
    assert list(store.resolve(asset=RAW)) == list(FIXTURES)
    assert dict(store.resolve(asset=SALES)) == {"2013": GOLDEN["2013"]}
    ledger = _ledger(tmp_path=tmp_path)
    steps = [
        (step.action, step.outcome)
        for step in ledger.read(row_type=StepRow)
        if step.asset == SALES and step.key == "2024"
    ]
    assert steps == [
        (StepAction.BUILD, StepOutcome.SUCCEEDED),
        (StepAction.PROFILE, StepOutcome.SUCCEEDED),
        (StepAction.VALIDATE, StepOutcome.FAILED),
    ]
    assert [version.key for version in ledger.read(row_type=VersionRow)] == ["2013"]
    # Its own profile is kept, as it was made
    assert {row.content_hash for row in ledger.read(row_type=ProfileRow)} == set(
        GOLDEN.values()
    )


def test_content_profiled_before_is_judged_by_the_profile_kept(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=("2024",))
    refund = FIXTURES["2024"].read_bytes().replace(b'"275000"', b'"-5"', 1)
    routes = _routes(files={"2024": _served(data=refund)})
    sleep = sleeper()
    (held,) = _held(
        output=_run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)
    )
    kept = profile_of(rows=_ledger(tmp_path=tmp_path).read(row_type=ProfileRow))
    sleep.clock.advance(by=timedelta(days=1))
    subjects = _watch_judging(monkeypatch=monkeypatch)
    # Were it profiled again it would end the run: the kept profile is used
    monkeypatch.setattr(runner_module, "profile_key", _refuse)

    again = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert [each.content_hash for each in _held(output=again)] == [held.content_hash]
    (subject,) = subjects
    assert subject.profile == kept


def test_a_build_and_its_failed_profile_are_recorded_together(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unprofiled(**_: object) -> None:
        msg = "synthetic profile error"
        raise ProfileError(msg)

    record = Ledger.record

    def killed(self: Ledger, *, rows: Sequence[Row]) -> None:
        # The run is killed as it records the key's failure
        if any(
            isinstance(row, StepRow) and row.action == StepAction.PROFILE
            for row in rows
        ):
            raise KeyboardInterrupt
        record(self, rows=rows)

    monkeypatch.setattr(runner_module, "profile_key", unprofiled)
    monkeypatch.setattr(Ledger, "record", killed)

    with pytest.raises(KeyboardInterrupt):
        _run(
            tmp_path=tmp_path,
            graph=_graph(tmp_path=tmp_path, keys=("2013",)),
            routes=_fixture_routes(),
            sleep=sleeper(),
        )

    monkeypatch.undo()
    # Nothing of the key is on record, so the next run builds it as missing,
    # not as a key built, and neither failed nor judged
    assert [
        step.action
        for step in _ledger(tmp_path=tmp_path).read(row_type=StepRow)
        if step.asset == SALES
    ] == []


def _refund() -> bytes:
    # Builds, as a whole number, but no price is below nothing
    return FIXTURES["2024"].read_bytes().replace(b'"275000"', b'"-5"', 1)


def _waiver(*, held: Held) -> Waiver:
    # The entry a person commits on finding the held data real
    (check,) = held.failed_checks
    assert check.measured is not None
    return Waiver(
        asset=held.asset,
        key=held.key,
        content_hash=held.content_hash,
        validator=check.validator,
        column_name=check.column_name,
        measured=check.measured,
        reason="a refund, checked against the source",
    )


def _held_refund(*, tmp_path: Path, graph: Graph, sleep: Sleeper) -> Held:
    routes = _with_2024(data=_refund())
    (held,) = _held(
        output=_run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)
    )
    # Within its backoff, which judging what was kept does not wait for
    sleep.clock.advance(by=timedelta(minutes=30))
    return held


def _released(*, held: Held) -> Built:
    return Built(
        asset=held.asset,
        key=held.key,
        outcome=StepOutcome.SUCCEEDED,
        content_hash=held.content_hash,
    )


def _no_rebuild(*, monkeypatch: pytest.MonkeyPatch) -> None:
    # Were the key built or profiled again it would end the run
    monkeypatch.setattr(runner_module, "build_key", _refuse)
    monkeypatch.setattr(runner_module, "profile_key", _refuse)


def test_a_waived_key_is_published_by_the_next_run_without_a_rebuild(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    held = _held_refund(tmp_path=tmp_path, graph=graph, sleep=sleep)
    waiver = _waiver(held=held)
    _no_rebuild(monkeypatch=monkeypatch)
    routes = _with_2024(data=_refund())

    released = _run_waived(
        tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep, waivers=(waiver,)
    )

    assert released.run.outcome == RunOutcome.SUCCEEDED
    assert released.results == (_released(held=held),)
    # Its raw is only asked after, and found unchanged
    assert routes.downloads() == []
    # Judged again from what was kept, before the plan, then published
    assert _steps(tmp_path=tmp_path, run=released.run.run) == [
        StepAction.PROBE,
        StepAction.VALIDATE,
        StepAction.PLAN,
        StepAction.PUBLISH,
    ]
    assert dict(_store(tmp_path=tmp_path).resolve(asset=SALES)) == {
        "2013": GOLDEN["2013"],
        "2024": held.content_hash,
    }
    ledger = _ledger(tmp_path=tmp_path)
    assert ledger.read(row_type=WaiverRow) == (waiver.row(run=released.run.run),)
    # The hold stays on record as it was, and the release is a version of its own
    assert [
        (version.run, version.content_hash, version.status)
        for version in ledger.read(row_type=VersionRow)
        if version.key == "2024"
    ] == [
        (held_run, held.content_hash, VersionStatus.HELD)
        for held_run in (_first_run(ledger=ledger),)
    ] + [(released.run.run, held.content_hash, VersionStatus.PUBLISHED)]
    checks = [
        check
        for check in ledger.read(row_type=CheckRow)
        if check.run == released.run.run
    ]
    # Every check again, the waived one still failed as it measured
    assert {(check.key, check.content_hash) for check in checks} == {
        ("2024", held.content_hash)
    }
    assert [
        (check.validator, check.column_name, check.measured)
        for check in checks
        if not check.passed
    ] == [(waiver.validator, waiver.column_name, waiver.measured)]
    assert _states(tmp_path=tmp_path, graph=graph, clock=sleep.clock) == {
        KeyState.CURRENT
    }


def test_a_backfill_releases_no_held_key_it_did_not_ask_for(tmp_path: Path) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    held = _held_refund(tmp_path=tmp_path, graph=graph, sleep=sleep)
    waivers = (_waiver(held=held),)
    routes = _with_2024(data=_refund())

    backfill = _run_asked(
        tmp_path=tmp_path,
        graph=graph,
        routes=routes,
        sleep=sleep,
        waivers=waivers,
        asked=KeyFilter(assets=frozenset({SALES}), first="2013", last="2013"),
    )
    scheduled = _run_waived(
        tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep, waivers=waivers
    )

    # Still held, so judged again by the next run that asks for it
    assert backfill.results == ()
    assert scheduled.results == (_released(held=held),)


def _first_run(*, ledger: Ledger) -> RunId:
    return ledger.read(row_type=RunRow)[0].run


def test_a_waiver_of_other_content_releases_nothing(tmp_path: Path) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    held = _held_refund(tmp_path=tmp_path, graph=graph, sleep=sleep)
    waiver = _waiver(held=held).model_copy(update={"content_hash": "b" * 64})

    again = _run_waived(
        tmp_path=tmp_path,
        graph=graph,
        routes=_with_2024(data=_refund()),
        sleep=sleep,
        waivers=(waiver,),
    )

    # Still held, so left as it was, waiting out its backoff
    assert again.results == ()
    assert again.run.outcome == RunOutcome.HELD
    assert _ledger(tmp_path=tmp_path).read(row_type=WaiverRow) == ()
    assert _steps(tmp_path=tmp_path, run=again.run.run) == [
        StepAction.PROBE,
        StepAction.PLAN,
    ]


def test_a_key_held_by_its_profile_alone_is_not_read_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    held = _held_refund(tmp_path=tmp_path, graph=graph, sleep=sleep)
    assert [check.validator for check in held.failed_checks] == [
        ValidatorName.VALUE_RANGE
    ]
    # Were any stored rows read, the run would end
    monkeypatch.setattr(DiskStore, "scan_object", _refuse)

    again = _run(
        tmp_path=tmp_path, graph=graph, routes=_with_2024(data=_refund()), sleep=sleep
    )

    assert again.results == ()
    assert again.run.outcome == RunOutcome.HELD
    assert _steps(tmp_path=tmp_path, run=again.run.run) == [
        StepAction.PROBE,
        StepAction.PLAN,
    ]


def _one_more(*, name: ValidatorName, monkeypatch: pytest.MonkeyPatch) -> None:
    # One more of a validator that reads the rows, so a stored check of it
    # cannot be matched to what it judged
    attached = runner_module.table_validators

    def more(**kwargs: object) -> object:
        validators = attached(**kwargs)  # ty: ignore[invalid-argument-type]
        (named,) = [each for each in validators if each.name == name]
        return (*validators, named)

    monkeypatch.setattr(runner_module, "table_validators", more)


def test_a_held_key_whose_row_validators_changed_is_judged_by_its_stored_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    held = _held_refund(tmp_path=tmp_path, graph=graph, sleep=sleep)
    waiver = _waiver(held=held)
    _one_more(name=ValidatorName.COLUMNS_MATCH, monkeypatch=monkeypatch)
    _no_rebuild(monkeypatch=monkeypatch)

    released = _run_waived(
        tmp_path=tmp_path,
        graph=graph,
        routes=_with_2024(data=_refund()),
        sleep=sleep,
        waivers=(waiver,),
    )

    assert released.results == (_released(held=held),)
    ledger = _ledger(tmp_path=tmp_path)
    checks = [
        check.validator
        for check in ledger.read(row_type=CheckRow)
        if check.run == released.run.run
    ]
    # Both judged the rows as stored
    assert [each for each in checks if each == ValidatorName.COLUMNS_MATCH] == [
        ValidatorName.COLUMNS_MATCH,
        ValidatorName.COLUMNS_MATCH,
    ]
    assert ledger.read(row_type=WaiverRow) == (waiver.row(run=released.run.run),)


def test_a_key_judged_again_by_its_stored_rows_and_still_failing_is_held_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    corrupted = FIXTURES["2024"].parents[1] / "corrupted"
    twice = corrupted / "a_transaction_id_used_twice.csv"
    routes = _with_2024(data=twice.read_bytes())
    sleep = sleeper()
    (held,) = _held(
        output=_run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)
    )
    sleep.clock.advance(by=timedelta(minutes=30))
    _one_more(name=ValidatorName.PRIMARY_KEY_UNIQUE, monkeypatch=monkeypatch)
    _no_rebuild(monkeypatch=monkeypatch)

    again = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    (still,) = _held(output=again)
    assert still.content_hash == held.content_hash
    assert [check.validator for check in still.failed_checks] == [
        ValidatorName.PRIMARY_KEY_UNIQUE,
        ValidatorName.PRIMARY_KEY_UNIQUE,
    ]
    assert again.run.outcome == RunOutcome.HELD
    assert _steps(tmp_path=tmp_path, run=again.run.run) == [
        StepAction.PROBE,
        StepAction.VALIDATE,
        StepAction.PLAN,
    ]
    assert [
        version.status
        for version in _ledger(tmp_path=tmp_path).read(row_type=VersionRow)
        if version.key == "2024"
    ] == [VersionStatus.HELD, VersionStatus.HELD]


def test_a_key_still_held_by_its_rows_on_a_later_day_records_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    corrupted = FIXTURES["2024"].parents[1] / "corrupted"
    twice = corrupted / "a_transaction_id_used_twice.csv"
    routes = _with_2024(data=twice.read_bytes())
    sleep = sleeper()
    # Late in the day, so the next run, within the hour's backoff, is on the
    # next, and the day in not_in_the_future's rule has changed
    sleep.clock.advance(by=timedelta(hours=21, minutes=40))
    _held(output=_run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep))
    sleep.clock.advance(by=timedelta(minutes=40))
    _no_rebuild(monkeypatch=monkeypatch)

    again = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert again.run.outcome == RunOutcome.HELD
    assert _steps(tmp_path=tmp_path, run=again.run.run) == [
        StepAction.PROBE,
        StepAction.PLAN,
    ]
    assert [
        version.status
        for version in _ledger(tmp_path=tmp_path).read(row_type=VersionRow)
        if version.key == "2024"
    ] == [VersionStatus.HELD]


def test_content_built_again_as_it_was_waived_is_released_as_it_is_built(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    held = _held_refund(tmp_path=tmp_path / "first", graph=graph, sleep=sleeper())
    waiver = _waiver(held=held)
    space = tmp_path / "second"

    built = _run_waived(
        tmp_path=space,
        graph=graph,
        routes=_with_2024(data=_refund()),
        sleep=sleeper(),
        waivers=(waiver,),
    )

    assert built.run.outcome == RunOutcome.SUCCEEDED
    assert _built(output=built)[SALES, "2024"] == held.content_hash
    assert _ledger(tmp_path=space).read(row_type=WaiverRow) == (
        waiver.row(run=built.run.run),
    )
    assert _statuses(tmp_path=space) == [VersionStatus.PUBLISHED] * len(GOLDEN)


def test_status_lists_only_the_checks_a_partly_waived_hold_still_fails(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    data = (
        FIXTURES["2024"]
        .read_bytes()
        .replace(b'"275000"', b'"-5"', 1)
        .replace(b'"ZZ2 7LM"', b'"NOT A POSTCODE"', 1)
    )
    first = _run(
        tmp_path=tmp_path / "first",
        graph=graph,
        routes=_with_2024(data=data),
        sleep=sleeper(),
    )
    (held,) = _held(output=first)
    price = next(each for each in held.failed_checks if each.column_name == "price")
    assert price.measured is not None
    waiver = Waiver(
        asset=held.asset,
        key=held.key,
        content_hash=held.content_hash,
        validator=price.validator,
        column_name=price.column_name,
        measured=price.measured,
        reason="synthetic: a genuine anomaly",
    )
    space = tmp_path / "second"

    again = _run_waived(
        tmp_path=space,
        graph=graph,
        routes=_with_2024(data=data),
        sleep=sleeper(),
        waivers=(waiver,),
    )

    (still,) = _held(output=again)
    assert price not in still.failed_checks
    reported = status(
        checked_at=again.run.started_at,
        exported=read_exported(root=space / "space" / ACCESS_CLASS),
    )
    (standing,) = reported.held
    assert standing.failed_checks == still.failed_checks


def test_a_held_key_that_would_be_built_otherwise_now_is_not_released(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    held = _held_refund(tmp_path=tmp_path, graph=graph, sleep=sleep)

    def changed_environment(**kwargs: object) -> CodeHashes:
        hashes = code_hashes(**kwargs)  # ty: ignore[invalid-argument-type]
        tables = {
            asset: each.model_copy(update={"environment_hash": "f" * 64})
            for asset, each in hashes.tables.items()
        }
        return hashes.model_copy(update={"tables": tables})

    monkeypatch.setattr(runner_module, "code_hashes", changed_environment)

    again = _run_waived(
        tmp_path=tmp_path,
        graph=graph,
        routes=_with_2024(data=_refund()),
        sleep=sleep,
        waivers=(_waiver(held=held),),
    )

    # Built again once its backoff has passed, as its data id changed; only the
    # key readers see is rebuilt now, to be compared with what they see
    assert list(_built(output=again)) == [(SALES, "2013")]
    assert _held(output=again) == []
    assert _ledger(tmp_path=tmp_path).read(row_type=WaiverRow) == ()


def test_a_held_key_whose_stored_profile_does_not_read_back_is_left_held(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    held = _held_refund(tmp_path=tmp_path, graph=graph, sleep=sleep)
    later = ProfileRow(
        content_hash=held.content_hash,
        column_name="price",
        statistic="a_statistic_added_later",
        category=None,
        value=1.0,
    )
    _ledger(tmp_path=tmp_path).record(rows=[later])

    again = _run_waived(
        tmp_path=tmp_path,
        graph=graph,
        routes=_with_2024(data=_refund()),
        sleep=sleep,
        waivers=(_waiver(held=held),),
    )

    # Built again once its backoff has passed, which fails at its profile
    assert again.results == ()
    assert _ledger(tmp_path=tmp_path).read(row_type=WaiverRow) == ()


def test_a_held_key_is_released_once_readers_see_what_it_reads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    routes = _with_2024(data=_refund())
    with monkeypatch.context() as patched:
        patched.setattr(DiskStore, "publish", _refuse)
        with pytest.raises(StoreError):
            _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)
    ledger = _ledger(tmp_path=tmp_path)
    (failed,) = [check for check in ledger.read(row_type=CheckRow) if not check.passed]
    assert failed.measured is not None
    waiver = Waiver(
        asset=failed.asset,
        key=failed.key,
        content_hash=failed.content_hash,
        validator=failed.validator,
        column_name=failed.column_name,
        measured=failed.measured,
        reason="a refund, checked against the source",
    )
    sleep.clock.advance(by=timedelta(minutes=20))

    # Its raw was never published, so it waits for the run that publishes it
    finished = _run_waived(
        tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep, waivers=(waiver,)
    )
    sleep.clock.advance(by=timedelta(minutes=20))
    released = _run_waived(
        tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep, waivers=(waiver,)
    )

    assert (SALES, "2024") not in _built(output=finished)
    assert _built(output=released) == {(SALES, "2024"): failed.content_hash}


def _tagged(*, data: bytes, etag: str) -> Reply:
    return Reply(status=200, headers={"content-type": CSV, "etag": etag}, body=data)


def _revised(*, etag: str, data: bytes) -> Routes:
    # 2013 as first fetched; 2024 as the source now offers it
    return _routes(
        files={
            "2013": _tagged(data=FIXTURES["2013"].read_bytes(), etag='"v1"'),
            "2024": _tagged(data=data, etag=etag),
        }
    )


# The same size as the fixture, so only the ETag tells the change
REVISED = FIXTURES["2024"].read_bytes().replace(b'"275000"', b'"275001"', 1)


def _published_once(*, tmp_path: Path, graph: Graph, sleep: Sleeper) -> RunOutput:
    first = _run(
        tmp_path=tmp_path,
        graph=graph,
        routes=_revised(etag='"v1"', data=FIXTURES["2024"].read_bytes()),
        sleep=sleep,
    )
    sleep.clock.advance(by=timedelta(days=1))
    return first


def test_a_changed_raw_file_rebuilds_exactly_its_descendants(tmp_path: Path) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    first = _published_once(tmp_path=tmp_path, graph=graph, sleep=sleep)
    routes = _revised(etag='"v2"', data=REVISED)

    second = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    built = _built(output=second)
    assert list(built) == [(RAW, "2024"), (SALES, "2024")]
    assert built[SALES, "2024"] != GOLDEN["2024"]
    assert second.run.outcome == RunOutcome.SUCCEEDED
    # Only the changed file is fetched, at both hops; the other is only asked after
    assert [place.rpartition("/")[2] for place in routes.downloads()] == [
        "pp-2024.csv"
    ] * 2
    assert _steps(tmp_path=tmp_path, run=second.run.run) == [
        StepAction.PROBE,
        StepAction.PLAN,
        StepAction.FETCH,
        StepAction.VALIDATE,
        *JUDGED_BUILD,
        StepAction.PUBLISH,
    ]
    store = _store(tmp_path=tmp_path)
    assert dict(store.resolve(asset=SALES)) == {
        "2013": GOLDEN["2013"],
        "2024": built[SALES, "2024"],
    }
    # The old record and bytes stay
    assert (
        store.snapshot(at=first.run.run)[KeyRef(asset=SALES, key="2024")]
        == (GOLDEN["2024"])
    )
    fetches = _ledger(tmp_path=tmp_path).read(row_type=FetchRow)
    assert [(each.key, each.etag) for each in fetches] == [
        ("2024", '"v1"'),
        ("2013", '"v1"'),
        ("2024", '"v2"'),
    ]
    # What the source said of each key, as the probe asked it
    probes = _ledger(tmp_path=tmp_path).read(row_type=ProbeRow)
    assert [(each.run, each.key, each.outcome, each.etag) for each in probes] == [
        (second.run.run, "2013", ProbeOutcome.UNCHANGED, '"v1"'),
        (second.run.run, "2024", ProbeOutcome.STALE, '"v2"'),
    ]
    sleep.clock.advance(by=timedelta(days=1))
    again = _revised(etag='"v2"', data=REVISED)

    third = _run(tmp_path=tmp_path, graph=graph, routes=again, sleep=sleep)

    assert third.results == ()
    assert again.downloads() == []
    assert _states(tmp_path=tmp_path, graph=graph, clock=sleep.clock) == {
        KeyState.CURRENT
    }


def test_a_file_fetched_again_as_it_was_changes_nothing(tmp_path: Path) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    first = _published_once(tmp_path=tmp_path, graph=graph, sleep=sleep)
    # A new ETag on the same bytes
    routes = _revised(etag='"v2"', data=FIXTURES["2024"].read_bytes())

    second = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    # Fetched and hashed, then nothing to rebuild or publish
    assert list(_built(output=second)) == [(RAW, "2024")]
    assert _steps(tmp_path=tmp_path, run=second.run.run) == [
        StepAction.PROBE,
        StepAction.PLAN,
        StepAction.FETCH,
        StepAction.VALIDATE,
    ]
    assert _manifests(tmp_path=tmp_path) == [f"{first.run.run}.json"]
    sleep.clock.advance(by=timedelta(days=1))
    again = _revised(etag='"v2"', data=FIXTURES["2024"].read_bytes())

    # Compared with the newest fetch from now on
    assert _run(tmp_path=tmp_path, graph=graph, routes=again, sleep=sleep).results == ()
    assert again.downloads() == []


def test_a_source_that_cannot_be_probed_is_fetched_again(tmp_path: Path) -> None:
    graph = _graph(tmp_path=tmp_path, keys=("2024",))
    sleep = sleeper()
    _run(tmp_path=tmp_path, graph=graph, routes=_fixture_routes(), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    # Refuses the HEAD, then sends the file
    moved = f"http://prod1.{LAND_REGISTRY}/pp-2024.csv"
    routes = Routes(
        replies={
            f"http://prod.{LAND_REGISTRY}/pp-2024.csv": [
                Reply(status=301, headers={"location": moved})
            ],
            moved: [NOT_FOUND, _served(data=FIXTURES["2024"].read_bytes())],
        }
    )

    second = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert list(_built(output=second)) == [(RAW, "2024")]
    assert routes.downloads()[-1] == moved
    assert second.run.outcome == RunOutcome.SUCCEEDED
    (probe,) = _ledger(tmp_path=tmp_path).read(row_type=ProbeRow)
    assert (probe.run, probe.outcome, probe.url) == (
        second.run.run,
        ProbeOutcome.FAILED,
        None,
    )
    assert probe.reason is not None
    assert "answered 404" in probe.reason


def test_a_changed_file_a_killed_run_fetched_is_taken_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    _published_once(tmp_path=tmp_path, graph=graph, sleep=sleep)

    def killed(*_: object, **__: object) -> None:
        raise KeyboardInterrupt

    with monkeypatch.context() as patched:
        # Killed once the changed file is fetched, while its table key is built
        patched.setattr(runner_module, "build_key", killed)
        with pytest.raises(KeyboardInterrupt):
            _run(
                tmp_path=tmp_path,
                graph=graph,
                routes=_revised(etag='"v2"', data=REVISED),
                sleep=sleep,
            )
    sleep.clock.advance(by=timedelta(hours=1))
    routes = _revised(etag='"v2"', data=REVISED)

    finished = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert list(_built(output=finished)) == [(RAW, "2024"), (SALES, "2024")]
    assert routes.downloads() == []
    assert _store(tmp_path=tmp_path).resolve(asset=SALES)["2024"] != GOLDEN["2024"]


def test_a_source_that_goes_back_to_an_earlier_file_is_fetched_again(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    _published_once(tmp_path=tmp_path, graph=graph, sleep=sleep)
    _run(
        tmp_path=tmp_path,
        graph=graph,
        routes=_revised(etag='"v2"', data=REVISED),
        sleep=sleep,
    )
    sleep.clock.advance(by=timedelta(days=1))
    back = _revised(etag='"v1"', data=FIXTURES["2024"].read_bytes())

    third = _run(tmp_path=tmp_path, graph=graph, routes=back, sleep=sleep)

    # Downloaded, not taken from the first run, so the ledger says what it sent
    assert list(_built(output=third)) == [(RAW, "2024"), (SALES, "2024")]
    assert back.downloads() != []
    assert _store(tmp_path=tmp_path).resolve(asset=SALES)["2024"] == GOLDEN["2024"]
    fetches = _ledger(tmp_path=tmp_path).read(row_type=FetchRow)
    assert [each.etag for each in fetches if each.key == "2024"] == [
        '"v1"',
        '"v2"',
        '"v1"',
    ]
    sleep.clock.advance(by=timedelta(days=1))
    again = _revised(etag='"v1"', data=FIXTURES["2024"].read_bytes())

    assert _run(tmp_path=tmp_path, graph=graph, routes=again, sleep=sleep).results == ()
    assert again.downloads() == []


def test_a_size_only_source_back_at_an_earlier_size_is_fetched_again(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()

    def offering(*, data: bytes) -> Routes:
        # No ETag or Last-Modified, so only the size tells one file from another
        return _routes(
            files={
                "2013": _served(data=FIXTURES["2013"].read_bytes()),
                "2024": _served(data=data),
            }
        )

    _run(
        tmp_path=tmp_path,
        graph=graph,
        routes=offering(data=FIXTURES["2024"].read_bytes()),
        sleep=sleep,
    )
    sleep.clock.advance(by=timedelta(days=1))
    longer = FIXTURES["2024"].read_bytes().replace(b'"275000"', b'"2750001"', 1)
    _run(tmp_path=tmp_path, graph=graph, routes=offering(data=longer), sleep=sleep)
    sleep.clock.advance(by=timedelta(days=1))
    # Other bytes of the first file's size
    routes = offering(data=REVISED)

    third = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    built = _built(output=third)
    assert list(built) == [(RAW, "2024"), (SALES, "2024")]
    assert routes.downloads() != []
    assert built[SALES, "2024"] != GOLDEN["2024"]


def test_a_held_download_the_source_still_offers_is_not_fetched_again(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    first = _published_once(tmp_path=tmp_path, graph=graph, sleep=sleep)

    second = _run(
        tmp_path=tmp_path,
        graph=graph,
        routes=_revised(etag='"v2"', data=ERROR_PAGE),
        sleep=sleep,
    )
    sleep.clock.advance(by=timedelta(days=1))
    routes = _revised(etag='"v2"', data=ERROR_PAGE)

    third = _run(tmp_path=tmp_path, graph=graph, routes=routes, sleep=sleep)

    assert [(type(each), each.asset, each.key) for each in second.results] == [
        (Held, RAW, "2024"),
        (Skipped, SALES, "2024"),
    ]
    # Readers keep what they saw; the hold stands without asking for it again
    assert third.results == ()
    assert third.run.outcome == RunOutcome.HELD
    assert routes.downloads() == []
    assert _manifests(tmp_path=tmp_path) == [f"{first.run.run}.json"]


def test_a_held_key_whose_raw_changed_is_built_again_not_released(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    held = _held_refund(tmp_path=tmp_path, graph=graph, sleep=sleep)
    waivers = (_waiver(held=held),)

    # Waived, but the source revised the file meanwhile
    second = _run_waived(
        tmp_path=tmp_path,
        graph=graph,
        routes=_revised(etag='"v2"', data=REVISED),
        sleep=sleep,
        waivers=waivers,
    )
    sleep.clock.advance(by=timedelta(days=1))
    third = _run_waived(
        tmp_path=tmp_path,
        graph=graph,
        routes=_revised(etag='"v2"', data=REVISED),
        sleep=sleep,
        waivers=waivers,
    )

    # The new raw is taken up; the key waits out its backoff to be built from it
    assert list(_built(output=second)) == [(RAW, "2024")]
    built = _built(output=third)
    assert list(built) == [(SALES, "2024")]
    assert built[SALES, "2024"] != held.content_hash
    # What the waiver named was never released, so no version of it waits
    assert [
        (version.content_hash, version.status)
        for version in _ledger(tmp_path=tmp_path).read(row_type=VersionRow)
        if version.key == "2024"
    ] == [
        (held.content_hash, VersionStatus.HELD),
        (built[SALES, "2024"], VersionStatus.PUBLISHED),
    ]
    assert _states(tmp_path=tmp_path, graph=graph, clock=sleep.clock) == {
        KeyState.CURRENT
    }


def _changed_then_gone() -> Routes:
    # 2024 is asked after and found changed, then not there to fetch
    asked = f"http://prod.{LAND_REGISTRY}/pp-2024.csv"
    moved = f"http://prod1.{LAND_REGISTRY}/pp-2024.csv"
    return Routes(
        replies={
            asked: [Reply(status=301, headers={"location": moved})],
            moved: [
                Reply(status=200, headers={"content-type": CSV, "etag": '"v2"'}),
                NOT_FOUND,
            ],
            f"http://prod.{LAND_REGISTRY}/pp-2013.csv": [
                _tagged(data=FIXTURES["2013"].read_bytes(), etag='"v1"')
            ],
        }
    )


def _watch_plans(*, monkeypatch: pytest.MonkeyPatch) -> list[Plan]:
    plans: list[Plan] = []
    planned = runner_module.next_plan

    def watched(  # noqa: PLR0913 - as next_plan takes them
        *,
        planned_at: datetime,
        expected: Mapping[AssetName, tuple[ExpectedKey, ...]],
        hashes: CodeHashes,
        holdings: Holdings,
        changed: Mapping[KeyRef, str],
        budget: Budget,
        asked: KeyFilter,
        proofs: Mapping[AssetName, ProofLevel],
    ) -> Plan:
        made = planned(
            planned_at=planned_at,
            expected=expected,
            hashes=hashes,
            holdings=holdings,
            changed=changed,
            budget=budget,
            asked=asked,
            proofs=proofs,
        )
        plans.append(made)
        return made

    monkeypatch.setattr(runner_module, "next_plan", watched)
    return plans


def test_what_a_changed_raw_waiting_out_its_backoff_refreshes_waits_for_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    _published_once(tmp_path=tmp_path, graph=graph, sleep=sleep)
    _run(tmp_path=tmp_path, graph=graph, routes=_changed_then_gone(), sleep=sleep)
    sleep.clock.advance(by=timedelta(minutes=10))
    plans = _watch_plans(monkeypatch=monkeypatch)

    third = _run(
        tmp_path=tmp_path, graph=graph, routes=_changed_then_gone(), sleep=sleep
    )

    # The plan takes nothing the run would then leave as it is
    (planned,) = plans
    assert planned.taken == ()
    (table,) = [
        each
        for each in planned.output.keys
        if (each.asset, each.key) == (SALES, "2024")
    ]
    assert f"as it reads {RAW} 2024, which is left too" in table.reason
    assert third.results == ()


def test_a_backfill_asks_no_source_after_a_key_it_does_not_take(
    tmp_path: Path,
) -> None:
    graph = _graph(tmp_path=tmp_path, keys=tuple(FIXTURES))
    sleep = sleeper()
    _published_once(tmp_path=tmp_path, graph=graph, sleep=sleep)
    routes = _revised(etag='"v1"', data=FIXTURES["2024"].read_bytes())

    backfill = _run_asked(
        tmp_path=tmp_path,
        graph=graph,
        routes=routes,
        sleep=sleep,
        waivers=(),
        asked=KeyFilter(assets=frozenset({SALES}), first="2013", last="2013"),
    )

    assert backfill.results == ()
    # Only the raw the key asked for reads is asked after, at both hops
    assert [
        (seen.method, seen.at.rpartition("/")[2])
        for seen in routes.seen
        if not seen.at.endswith(ROBOTS)
    ] == [("HEAD", "pp-2013.csv")] * 2

from typing import TYPE_CHECKING

from fryer.core.ids import ContentHash, RunId
from fryer.store.exported import NOTHING, exported, exported_profiles
from fryer.store.ledger_export import RunOutcome, RunRow, SnapshotEntryRow
from fryer.ui.asset import (
    AssetSnapshot,
    ProfileGap,
    ProfilePoint,
    asset_history,
    asset_names,
    profile_over_time,
)
from fryer.ui.data_graph import asset_hash
from tests.store.sample_export import (
    FIRST,
    GIT_SHA,
    RAW,
    RAW_2024,
    RAW_2025,
    SALES,
    SALES_2024,
    SALES_2025,
    SECOND,
    sample_time,
    synthetic_hash,
)
from tests.ui.asset_space import PLANNED, asset_space, unreadable_space

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.store.exported import Exported

OTHER = "synthetic.other"
RUNS = tuple(RunId(f"run-{each}") for each in range(4))
OLD, NEW = (ContentHash(synthetic_hash(label=each)) for each in ("old", "new"))


def _entry(*, run: RunId, asset: str, key: str, content: str) -> SnapshotEntryRow:
    return SnapshotEntryRow(
        run=run, asset=asset, key=key, content_hash=ContentHash(content)
    )


def _rolled_back() -> Exported:
    # A key rebuilt to other content, then a rollback to before the asset was
    # first published, and a snapshot after that leaves it unpublished still
    runs = tuple(
        RunRow(
            run=run,
            started_at=sample_time(day=index + 1, minute=0),
            ended_at=None,
            git_sha=GIT_SHA,
            git_dirty=False,
            image_digest=None,
            outcome=RunOutcome.SUCCEEDED,
        )
        for index, run in enumerate(RUNS)
    )
    entries = (
        _entry(run=RUNS[0], asset=SALES, key="2024", content=OLD),
        _entry(run=RUNS[0], asset=SALES, key="2025", content=OLD),
        _entry(run=RUNS[1], asset=SALES, key="2024", content=NEW),
        _entry(run=RUNS[1], asset=SALES, key="2025", content=OLD),
        _entry(run=RUNS[2], asset=OTHER, key="all", content=OLD),
        _entry(run=RUNS[3], asset=OTHER, key="all", content=NEW),
    )
    return NOTHING.model_copy(update={"runs": runs, "snapshot_entries": entries})


def test_every_asset_planned_or_published_can_be_picked(tmp_path: Path) -> None:
    known = exported(root=asset_space(folder=tmp_path))

    assert asset_names(plan=PLANNED, exported=known) == (SALES, RAW)
    assert asset_names(plan=PLANNED, exported=_rolled_back()) == (SALES, RAW, OTHER)


def test_the_history_is_each_snapshot_that_gave_the_asset_other_keys(
    tmp_path: Path,
) -> None:
    known = exported(root=asset_space(folder=tmp_path))

    # Each published its snapshot at the end of its publish step
    assert asset_history(exported=known, asset=SALES) == (
        AssetSnapshot(
            run=FIRST,
            published_at=sample_time(day=1, minute=10),
            content_hash=asset_hash(asset=SALES, keys={"2024": SALES_2024}),
            keys={"2024": SALES_2024},
            added=("2024",),
            changed=(),
            removed=(),
        ),
        AssetSnapshot(
            run=SECOND,
            published_at=sample_time(day=2, minute=5),
            content_hash=asset_hash(
                asset=SALES, keys={"2024": SALES_2024, "2025": SALES_2025}
            ),
            keys={"2024": SALES_2024, "2025": SALES_2025},
            added=("2025",),
            changed=(),
            removed=(),
        ),
    )
    # Its raw changed in the first snapshot alone
    assert [each.run for each in asset_history(exported=known, asset=RAW)] == [FIRST]
    assert asset_history(exported=known, asset=RAW)[0].keys == {
        "2024": RAW_2024,
        "2025": RAW_2025,
    }


def test_a_key_rebuilt_and_a_rollback_past_the_first_publish_are_changes() -> None:
    history = asset_history(exported=_rolled_back(), asset=SALES)

    assert [(each.run, each.added, each.changed, each.removed) for each in history] == [
        (RUNS[0], ("2024", "2025"), (), ()),
        (RUNS[1], (), ("2024",), ()),
        (RUNS[2], (), (), ("2024", "2025")),
    ]
    assert history[2].keys == {}
    # A run with no publish step is taken as published when it started
    assert history[1].published_at == sample_time(day=2, minute=0)


def test_the_profile_over_time_sums_the_stored_profiles_of_each_snapshot(
    tmp_path: Path,
) -> None:
    root = asset_space(folder=tmp_path)
    known = exported(root=root)

    sales = profile_over_time(
        root=root, history=asset_history(exported=known, asset=SALES)
    )
    raw = profile_over_time(root=root, history=asset_history(exported=known, asset=RAW))

    # The postcode is not counted once 2025, which has none, is published
    assert sales == (
        ProfilePoint(run=FIRST, rows=3, nulls={"price": 1, "postcode": 1}),
        ProfilePoint(run=SECOND, rows=5, nulls={"price": 1}),
    )
    # Raw is never profiled
    assert raw == (ProfilePoint(run=FIRST, rows=ProfileGap.NOT_STORED, nulls={}),)


def test_a_snapshot_that_holds_no_key_of_the_asset_holds_no_rows(
    tmp_path: Path,
) -> None:
    history = asset_history(exported=_rolled_back(), asset=SALES)

    points = profile_over_time(root=tmp_path / "open", history=history)

    assert points[2] == ProfilePoint(run=RUNS[2], rows=0, nulls={})


def test_a_stored_profile_that_does_not_read_back_is_shown_as_unreadable(
    tmp_path: Path,
) -> None:
    root = unreadable_space(folder=tmp_path)
    history = asset_history(exported=exported(root=root), asset=SALES)

    # As a run fails the keys judged against it, not the run
    assert profile_over_time(root=root, history=history) == (
        ProfilePoint(run=FIRST, rows=3, nulls={"price": 1, "postcode": 1}),
        ProfilePoint(run=SECOND, rows=ProfileGap.UNREADABLE, nulls={}),
    )


def test_a_profile_that_does_not_read_back_outweighs_one_not_stored(
    tmp_path: Path,
) -> None:
    mixed = AssetSnapshot(
        run=SECOND,
        published_at=sample_time(day=2, minute=5),
        content_hash=asset_hash(asset=SALES, keys={}),
        keys={"2024": RAW_2024, "2025": SALES_2025},
        added=(),
        changed=(),
        removed=(),
    )

    points = profile_over_time(root=unreadable_space(folder=tmp_path), history=(mixed,))

    assert points == (ProfilePoint(run=SECOND, rows=ProfileGap.UNREADABLE, nulls={}),)


def test_a_space_no_run_has_finished_in_holds_no_profile(tmp_path: Path) -> None:
    assert exported_profiles(root=tmp_path / "open", contents={SALES_2024}) == ()


def test_only_the_profiles_of_the_contents_asked_for_are_read(tmp_path: Path) -> None:
    rows = exported_profiles(root=asset_space(folder=tmp_path), contents={SALES_2025})

    assert rows
    assert {each.content_hash for each in rows} == {SALES_2025}

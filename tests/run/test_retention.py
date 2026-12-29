from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.core.clock import FrozenClock
from fryer.core.ids import ContentHash, DataId, RunId
from fryer.core.settings import Env, Settings
from fryer.run.lock import LockError, write_lock
from fryer.run.output import Removed
from fryer.run.retention import RetentionError, retain
from fryer.run.rollback import RollbackError, rollback
from fryer.run.runner import LEDGER
from fryer.store import objects as objects_module
from fryer.store.disk import DiskStore
from fryer.store.exported import exported
from fryer.store.files import point
from fryer.store.interface import KeyRef
from fryer.store.ledger import Ledger
from fryer.store.ledger_export import (
    RunOutcome,
    RunRow,
    SnapshotEntryRow,
    VersionRow,
    VersionStatus,
)
from fryer.store.lookup import ACCESS_CLASS
from fryer.store.manifests import CURRENT, MANIFESTS
from fryer.ui.snapshot import newest_snapshot, published
from tests.run.headroom import HEADROOM
from tests.run.test_runner import CODE
from tests.store.sample_export import synthetic_hash

if TYPE_CHECKING:
    from collections.abc import Mapping

KEPT_FOR = timedelta(days=30)
START = datetime(2026, 11, 1, 2, 0, tzinfo=UTC)
SALES = "example.sales"
Y2024 = KeyRef(asset=SALES, key="2024")
Y2025 = KeyRef(asset=SALES, key="2025")
RAW = KeyRef(asset=f"raw.{SALES}", key="2024")
FIRST, SECOND, THIRD = (
    RunId("20261101T020000Z-0001"),
    RunId("20261102T020000Z-0002"),
    RunId("20261103T020000Z-0003"),
)


class Killed(BaseException):
    # Raised where a kill would stop the process, and caught by no handler
    pass


class Space:
    # A store and its ledger on disk, written as runs would write them, with
    # a clock that moves a day for each run
    def __init__(self, *, tmp_path: Path) -> None:
        self.location = tmp_path / "space"
        self.store = DiskStore(location=self.location)
        self.ledger = Ledger(folder=self.location / LEDGER)
        self.clock = FrozenClock(at=START)

    def table(self, *, label: str) -> ContentHash:
        return self.store.put_table(
            table=pl.LazyFrame({"label": [label]}), primary_key=["label"], digits={}
        )

    def raw(self, *, label: str) -> ContentHash:
        source = self.location.parent / f"{label}.csv"
        source.write_text(label, encoding="utf-8")
        return self.store.put_raw(source=source)

    def begun(self, *, run: RunId) -> RunRow:
        row = RunRow(
            run=run,
            started_at=self.clock.now(),
            ended_at=None,
            git_sha=CODE.git_sha,
            git_dirty=False,
            image_digest=None,
            outcome=RunOutcome.INTERRUPTED,
        )
        self.ledger.record(rows=[row])
        return row

    def ended(self, *, row: RunRow) -> None:
        self.clock.advance(by=timedelta(minutes=10))
        self.ledger.end_run(
            run=row.model_copy(
                update={"ended_at": self.clock.now(), "outcome": RunOutcome.SUCCEEDED}
            )
        )

    def published(self, *, run: RunId, pointers: Mapping[KeyRef, ContentHash]) -> None:
        row = self.begun(run=run)
        self.store.publish(run=run, pointers=pointers)
        self.recorded(run=run)
        self.ended(row=row)
        self.clock.advance(by=timedelta(days=1))

    def recorded(self, *, run: RunId) -> None:
        self.ledger.record(
            rows=[
                SnapshotEntryRow(run=run, asset=ref.asset, key=ref.key, content_hash=c)
                for ref, c in self.store.snapshot(at=run).items()
            ]
        )

    def version(
        self, *, run: RunId, ref: KeyRef, content: ContentHash, status: VersionStatus
    ) -> None:
        part = synthetic_hash(label="part")
        self.ledger.record(
            rows=[
                VersionRow(
                    run=run,
                    asset=ref.asset,
                    key=ref.key,
                    content_hash=content,
                    data_id=DataId(synthetic_hash(label=f"{ref.named} {content}")),
                    code_hash=part,
                    config_hash=part,
                    environment_hash=part,
                    inputs_hash=part,
                    bytes=self.store.size(content=content),
                    status=status,
                )
            ]
        )

    def retained(self) -> list[str]:
        return self.retain(pinned=frozenset(), dry_run=False)

    def retain(self, *, pinned: frozenset[RunId], dry_run: bool) -> list[str]:
        output = retain(
            settings=_settings(location=self.location),
            clock=self.clock,
            kept_for=KEPT_FOR,
            pinned=pinned,
            dry_run=dry_run,
        )
        return [*output.snapshots, *(each.content_hash for each in output.objects)]

    def later(self) -> None:
        # Past the period the last snapshot replaced is kept for
        self.clock.advance(by=KEPT_FOR)

    def tmp(self) -> list[str]:
        return sorted(path.name for path in (self.root / "tmp").iterdir())

    @property
    def root(self) -> Path:
        return self.location / ACCESS_CLASS


def _settings(*, location: Path | None) -> Settings:
    return Settings(
        env=Env.DEV, path_write=location, path_read=(), min_free_bytes=HEADROOM
    )


def _three_nights(*, space: Space) -> tuple[ContentHash, ContentHash, ContentHash]:
    # 2024 built twice, then 2025 added: the first 2024 only the first
    # snapshot points at; raw never changes
    raw = space.raw(label="raw")
    old, new, added = (space.table(label=each) for each in ("old", "new", "added"))
    space.published(run=FIRST, pointers={RAW: raw, Y2024: old})
    space.published(run=SECOND, pointers={Y2024: new})
    space.published(run=THIRD, pointers={Y2025: added})
    return old, new, added


def test_a_snapshot_replaced_long_ago_goes_with_what_only_it_pointed_at(
    tmp_path: Path,
) -> None:
    space = Space(tmp_path=tmp_path)
    old, new, added = _three_nights(space=space)
    size = space.store.size(content=old)
    space.later()

    output = retain(
        settings=_settings(location=space.location),
        clock=space.clock,
        kept_for=KEPT_FOR,
        pinned=frozenset(),
        dry_run=False,
    )

    assert output.snapshots == (FIRST, SECOND)
    assert output.objects == (Removed(content_hash=old, bytes=size),)
    assert output.replaced_before == space.clock.now() - KEPT_FOR
    assert space.store.runs() == (THIRD,)
    assert set(space.store.contents()) == {new, added}
    assert space.store.snapshot(at=None)[Y2024] == new
    # Raw is kept for ever, and the object store never lists it
    assert space.store.holds(content=space.store.snapshot(at=None)[RAW])


def test_a_snapshot_replaced_within_the_period_is_kept_with_its_objects(
    tmp_path: Path,
) -> None:
    space = Space(tmp_path=tmp_path)
    old, new, _ = _three_nights(space=space)
    # Second replaced first a day before third replaced second
    space.clock.advance(by=KEPT_FOR - timedelta(days=2))

    assert space.retained() == [FIRST, old]
    assert space.store.runs() == (SECOND, THIRD)
    assert space.store.snapshot(at=SECOND)[Y2024] == new
    assert space.store.holds(content=new)


def test_the_current_snapshot_is_kept_however_old(tmp_path: Path) -> None:
    space = Space(tmp_path=tmp_path)
    old = space.table(label="old")
    space.published(run=FIRST, pointers={Y2024: old})
    space.later()

    assert space.retained() == []
    assert space.store.runs() == (FIRST,)
    assert space.store.contents() == (old,)


def test_a_pinned_snapshot_is_kept_with_its_objects(tmp_path: Path) -> None:
    space = Space(tmp_path=tmp_path)
    old, _, _ = _three_nights(space=space)
    space.later()

    assert space.retain(pinned=frozenset({FIRST}), dry_run=False) == [SECOND]
    assert space.store.runs() == (FIRST, THIRD)
    assert space.store.snapshot(at=FIRST)[Y2024] == old
    assert space.store.holds(content=old)


def test_a_pin_of_a_run_with_no_snapshot_is_refused_with_nothing_removed(
    tmp_path: Path,
) -> None:
    space = Space(tmp_path=tmp_path)
    _three_nights(space=space)
    space.later()

    with pytest.raises(RetentionError) as refused:
        space.retain(pinned=frozenset({RunId("20200101T000000Z-0000")}), dry_run=False)

    assert "no snapshot is kept for 20200101T000000Z-0000" in str(refused.value)
    assert space.store.runs() == (FIRST, SECOND, THIRD)


def test_a_dry_run_lists_what_would_go_and_removes_nothing(tmp_path: Path) -> None:
    space = Space(tmp_path=tmp_path)
    old, new, added = _three_nights(space=space)
    space.later()
    # As a write killed part way leaves it
    (space.root / "tmp" / "left").mkdir(parents=True)

    assert space.retain(pinned=frozenset(), dry_run=True) == [FIRST, SECOND, old]
    assert space.store.runs() == (FIRST, SECOND, THIRD)
    assert set(space.store.contents()) == {old, new, added}
    assert space.tmp() == ["left"]
    assert space.retained() == [FIRST, SECOND, old]
    assert space.tmp() == []


def test_what_the_ledger_may_yet_publish_or_judge_again_is_kept(
    tmp_path: Path,
) -> None:
    space = Space(tmp_path=tmp_path)
    old, _, _ = _three_nights(space=space)
    pending, held, rejected = (
        space.table(label=each) for each in ("pending", "held", "rejected")
    )
    space.version(run=THIRD, ref=Y2024, content=pending, status=VersionStatus.PENDING)
    space.version(run=THIRD, ref=Y2025, content=held, status=VersionStatus.HELD)
    space.version(run=SECOND, ref=Y2024, content=old, status=VersionStatus.PUBLISHED)
    space.version(run=THIRD, ref=Y2025, content=rejected, status=VersionStatus.REJECTED)
    space.later()

    assert space.retained() == [FIRST, SECOND, *sorted([old, rejected])]
    assert space.store.holds(content=pending)
    assert space.store.holds(content=held)


def test_a_manifest_the_ledger_does_not_record_is_kept(tmp_path: Path) -> None:
    space = Space(tmp_path=tmp_path)
    old, new = space.table(label="old"), space.table(label="new")
    space.published(run=FIRST, pointers={Y2024: old})
    space.begun(run=SECOND)
    space.store.publish(run=SECOND, pointers={Y2024: new})
    # As a publish killed between its link and its swap leaves it
    point(
        current=space.root / CURRENT,
        target=Path(MANIFESTS) / f"{FIRST}.json",
        tmp=space.root / "tmp",
    )
    space.later()

    assert space.retained() == []
    assert space.store.runs() == (FIRST, SECOND)
    assert space.store.holds(content=new)


def test_a_publish_the_ledger_has_not_recorded_is_settled_first(
    tmp_path: Path,
) -> None:
    space = Space(tmp_path=tmp_path)
    old, new = space.table(label="old"), space.table(label="new")
    space.published(run=FIRST, pointers={Y2024: old})
    # Killed after its swap, before the ledger recorded it
    space.begun(run=SECOND)
    space.store.publish(run=SECOND, pointers={Y2024: new})
    space.later()

    with pytest.raises(RetentionError) as refused:
        space.retained()

    assert f"readers see what run {SECOND} published" in str(refused.value)
    assert space.store.runs() == (FIRST, SECOND)


def test_a_snapshot_is_kept_until_a_later_run_that_published_has_ended(
    tmp_path: Path,
) -> None:
    space = Space(tmp_path=tmp_path)
    old, new = space.table(label="old"), space.table(label="new")
    space.published(run=FIRST, pointers={Y2024: old})
    # Recorded, but killed before it ended, so when readers moved is not known
    space.begun(run=SECOND)
    space.store.publish(run=SECOND, pointers={Y2024: new})
    space.recorded(run=SECOND)
    space.later()

    assert space.retained() == []
    assert space.store.runs() == (FIRST, SECOND)


def test_the_snapshot_the_newest_ledger_export_names_is_kept(
    tmp_path: Path,
) -> None:
    space = Space(tmp_path=tmp_path)
    old, new = space.table(label="old"), space.table(label="new")
    space.published(run=FIRST, pointers={Y2024: old})
    space.ledger.export(root=space.root, run=FIRST)
    # Ended in the ledger, but stopped before its export was written, so the
    # console and fryer status still read the first snapshot
    space.published(run=SECOND, pointers={Y2024: new})
    space.later()

    assert space.retained() == []
    shown = newest_snapshot(exported=exported(root=space.root))
    assert shown is not None
    assert shown.run.run == FIRST
    frame = published(
        root=space.root, exported=exported(root=space.root), snapshot=shown, asset=SALES
    )
    assert frame is not None
    assert frame.frame.collect()["label"].to_list() == ["old"]


def test_a_snapshot_the_newest_export_no_longer_names_goes(tmp_path: Path) -> None:
    space = Space(tmp_path=tmp_path)
    old, new = space.table(label="old"), space.table(label="new")
    space.published(run=FIRST, pointers={Y2024: old})
    space.ledger.export(root=space.root, run=FIRST)
    space.published(run=SECOND, pointers={Y2024: new})
    space.ledger.export(root=space.root, run=SECOND)
    space.later()

    assert space.retained() == [FIRST, old]


def test_retention_is_refused_while_a_run_holds_the_lock(tmp_path: Path) -> None:
    space = Space(tmp_path=tmp_path)
    _three_nights(space=space)
    space.later()

    with write_lock(location=space.location), pytest.raises(LockError):
        space.retained()

    assert space.store.runs() == (FIRST, SECOND, THIRD)


def test_retention_needs_the_space_a_run_writes_to(tmp_path: Path) -> None:
    with pytest.raises(RetentionError) as refused:
        retain(
            settings=_settings(location=None),
            clock=FrozenClock(at=START),
            kept_for=KEPT_FOR,
            pinned=frozenset(),
            dry_run=False,
        )

    assert "needs FRYER_PATH_WRITE" in str(refused.value)
    assert list(tmp_path.iterdir()) == []


def test_a_retention_killed_among_the_objects_leaves_every_kept_snapshot_whole(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    space = Space(tmp_path=tmp_path)
    old, new, added = _three_nights(space=space)
    stray = space.table(label="stray")
    space.later()

    def killed(**_: object) -> None:
        raise Killed

    with monkeypatch.context() as patched:
        # The first object moved into tmp/, the kill before it is emptied
        patched.setattr(objects_module, "sync", killed)
        with pytest.raises(Killed):
            space.retained()

    assert space.store.runs() == (THIRD,)
    assert all(
        space.store.holds(content=each)
        for each in space.store.snapshot(at=None).values()
    )
    # Not taken for an object: under objects/ it is whole or not there
    assert not space.store.holds(content=min(old, stray))
    assert len(space.tmp()) == 1
    assert space.retained() == [max(old, stray)]
    assert space.tmp() == []
    assert set(space.store.contents()) == {new, added}


def test_a_retention_killed_among_the_snapshots_leaves_their_objects(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    space = Space(tmp_path=tmp_path)
    old, _, _ = _three_nights(space=space)
    space.later()
    unlink = Path.unlink

    def killed_at_second(self: Path, *, missing_ok: bool = False) -> None:
        if self.name == f"{SECOND}.json":
            raise Killed
        unlink(self, missing_ok=missing_ok)

    with monkeypatch.context() as patched:
        patched.setattr(Path, "unlink", killed_at_second)
        with pytest.raises(Killed):
            space.retained()

    assert space.store.runs() == (SECOND, THIRD)
    assert space.store.holds(content=old)
    assert space.retained() == [SECOND, old]


def test_a_rollback_to_a_snapshot_retention_removed_is_refused(
    tmp_path: Path,
) -> None:
    space = Space(tmp_path=tmp_path)
    _three_nights(space=space)
    space.later()
    space.retained()

    with pytest.raises(RollbackError) as refused:
        rollback(
            settings=_settings(location=space.location),
            clock=space.clock,
            code=CODE,
            to=FIRST,
        )

    assert f"run {FIRST}'s snapshot is no longer kept" in str(refused.value)


def test_a_retention_of_an_empty_space_removes_nothing(tmp_path: Path) -> None:
    space = Space(tmp_path=tmp_path)

    assert space.retained() == []
    assert not space.root.exists()

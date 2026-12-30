from datetime import timedelta
from typing import TYPE_CHECKING

from fryer.core.ids import ContentHash, RunId
from fryer.store.exported import NOTHING, exported
from fryer.store.interface import Keyed, KeyRef
from fryer.store.ledger_export import ProbeOutcome, StepAction, StepOutcome, StepRow
from fryer.ui.sources import sources
from tests.run.sample_output import THIRD
from tests.store.sample_export import (
    FIRST,
    RAW,
    RAW_2024,
    RAW_2025,
    SECOND,
    sample_time,
    synthetic_hash,
)
from tests.ui.space import sample_space

if TYPE_CHECKING:
    from pathlib import Path

    import pytest

    from fryer.store.exported import Exported

# A source no fetch of which has yet got through
DOWN = "raw.example.down"
# A source fetched, but never published
HELD = "raw.example.held"
NEW_2025 = ContentHash(synthetic_hash(label="raw 2025, republished"))
CHANGED_ETAG = f"the source changed since run {FIRST} fetched it: its ETag changed"


def step(*, run: RunId, action: StepAction, asset: str | None, day: int) -> StepRow:
    failed = asset == DOWN
    return StepRow(
        run=run,
        action=action,
        asset=asset,
        key="2026" if action == StepAction.FETCH else None,
        started_at=sample_time(day=day, minute=1),
        ended_at=sample_time(day=day, minute=2),
        bytes_written=0,
        spend_gbp=0.0,
        outcome=StepOutcome.FAILED if failed else StepOutcome.SUCCEEDED,
        error="the source answered 503" if failed else None,
        proof_kind=None,
        proof_keys=None,
    )


def third_run(*, known: Exported) -> Exported:
    # A third run probes all it may, fetches 2024 again to the same bytes
    # under a new ETag and 2025 to new bytes, and fails a second time in a
    # row to fetch from a source that is down
    fetched_2024, fetched_2025 = known.fetches
    probed_2024, _ = known.probes
    changed = probed_2024.model_copy(
        update={
            "run": THIRD,
            "probed_at": sample_time(day=3, minute=1),
            "outcome": ProbeOutcome.STALE,
            "etag": '"etag-2024, again"',
            "reason": CHANGED_ETAG,
        }
    )
    again = {"run": THIRD, "fetched_at": sample_time(day=3, minute=3)}
    again_2024 = fetched_2024.model_copy(update=again | {"etag": '"etag-2024, again"'})
    again_2025 = fetched_2025.model_copy(update=again | {"content_hash": NEW_2025})
    return known.model_copy(
        update={
            "steps": (
                *known.steps,
                step(run=FIRST, action=StepAction.FETCH, asset=DOWN, day=1),
                step(run=SECOND, action=StepAction.FETCH, asset=DOWN, day=2),
                step(run=THIRD, action=StepAction.PROBE, asset=None, day=3),
            ),
            "fetches": (*known.fetches, again_2024, again_2025),
            "probes": (*known.probes, changed),
        }
    )


def test_every_source_shows_its_last_probe_and_change(tmp_path: Path) -> None:
    known = exported(root=sample_space(folder=tmp_path))

    (source,) = sources(exported=known)

    assert source.asset == RAW
    assert source.hosts == ("example.com", "files.example.com")
    assert source.probe == known.steps[11]
    assert source.probe.run == SECOND
    assert [each.key for each in source.keys] == ["2024", "2025"]
    for each, fetch, seen in zip(
        source.keys, known.fetches, (RAW_2024, RAW_2025), strict=True
    ):
        assert each.newest == fetch
        assert each.changed == fetch
        assert each.seen == seen
        assert each.failing is None


def test_a_fetch_of_the_same_bytes_is_no_change(tmp_path: Path) -> None:
    known = third_run(known=exported(root=sample_space(folder=tmp_path)))

    _, raw = sources(exported=known)
    k2024, k2025 = raw.keys

    assert k2024.newest == known.fetches[2]
    assert k2024.newest.etag == '"etag-2024, again"'
    assert k2024.changed == known.fetches[0]
    assert k2025.changed == known.fetches[3]
    assert k2025.changed.content_hash == NEW_2025
    # Readers see the new bytes only once a run publishes them
    assert k2025.seen == RAW_2025


def test_each_key_shows_what_its_newest_probe_saw(tmp_path: Path) -> None:
    known = third_run(known=exported(root=sample_space(folder=tmp_path)))

    down, raw = sources(exported=known)
    k2024, k2025 = raw.keys

    assert k2024.probed == known.probes[-1]
    # The third run's probe of 2025 is not in the ledger, as an older one's
    # would not be, so the newest it kept stands
    assert k2025.probed == known.probes[1]
    assert k2025.probed.outcome == ProbeOutcome.FAILED
    (never,) = down.keys
    assert never.probed is None


def test_each_fetch_and_probe_is_keyed_once_however_many_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The probes gain a row for every held raw key on every run that probes,
    # so a page that scanned them all for each key would slow with its square
    known = third_run(known=exported(root=sample_space(folder=tmp_path)))
    keyed: list[Keyed] = []

    def counted(cls: type[KeyRef], *, item: Keyed) -> KeyRef:
        keyed.append(item)
        return cls(asset=item.asset, key=item.key)

    monkeypatch.setattr(KeyRef, "of", classmethod(counted))

    sources(exported=known)

    assert len(keyed) == len(known.fetches) + len(known.probes)


def test_a_run_probing_what_readers_see_probes_every_source_fetched(
    tmp_path: Path,
) -> None:
    known = third_run(known=exported(root=sample_space(folder=tmp_path)))

    down, raw = sources(exported=known)

    assert raw.probe == known.steps[-1]
    assert raw.probe.asset is None
    # Nothing of it was fetched, so there was nothing to ask it after
    assert down.probe is None


def test_a_source_failing_shows_its_failures_and_backoff(tmp_path: Path) -> None:
    known = third_run(known=exported(root=sample_space(folder=tmp_path)))

    down, _ = sources(exported=known)
    (key,) = down.keys

    assert down.asset == DOWN
    assert down.hosts == ()
    assert key.newest is None
    assert key.changed is None
    assert key.seen is None
    assert key.failing is not None
    assert key.failing.streak.attempts == 2  # noqa: PLR2004 - two runs failed
    assert key.failing.streak.last.run == SECOND
    # An hour after the first failure, doubled for the second
    assert key.failing.retry_at == sample_time(day=2, minute=1) + timedelta(hours=2)


def test_a_space_nothing_was_fetched_in_has_no_sources() -> None:
    assert sources(exported=NOTHING) == ()


def test_a_raw_key_its_validators_held_shows_as_failing(tmp_path: Path) -> None:
    known = exported(root=sample_space(folder=tmp_path))
    # The raw validators judge a fetch in a step of its own, on the same key
    fetched = known.steps[4]
    judged = fetched.model_copy(
        update={"action": StepAction.VALIDATE, "outcome": StepOutcome.HELD}
    )
    held = known.model_copy(
        update={"steps": (*known.steps[:5], judged, *known.steps[5:])}
    )

    (source,) = sources(exported=held)
    _, k2025 = source.keys

    assert k2025.key == fetched.key
    assert k2025.failing is not None
    assert k2025.failing.streak.last == judged


def test_a_run_probing_what_readers_see_asks_no_source_held_from_them(
    tmp_path: Path,
) -> None:
    known = third_run(known=exported(root=sample_space(folder=tmp_path)))
    # Fetched before the third run, but its validators held every fetch, so
    # no snapshot names it and the third run's probe did not ask it
    (fetched, *_) = known.fetches
    quarantined = fetched.model_copy(update={"asset": HELD})
    held = known.model_copy(update={"fetches": (*known.fetches, quarantined)})

    _, other, raw = sources(exported=held)

    assert other.asset == HELD
    assert other.probe is None
    assert raw.probe == known.steps[-1]

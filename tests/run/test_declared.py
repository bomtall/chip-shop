import pytest

from fryer.core.golden import Golden
from fryer.core.ids import DataId
from fryer.run.comparison import Comparison
from fryer.run.declared import unchanged, undeclared
from fryer.run.planner import AssetHashes
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import RunOutcome, RunRow
from tests.run.goldens import FixedGoldens
from tests.run.test_attempts import FIRST, SECOND
from tests.run.test_estimates import SALES, synthetic_content, version_row
from tests.store.sample_export import sample_time, synthetic_hash

PUBLISHED = synthetic_content(label="published")
COMMIT = synthetic_hash(label="commit")[:40]
# Built by the code readers see, at COMMIT
SEEN = version_row(key="2024", content=PUBLISHED, size=100)
SEEN_2024 = KeyRef(asset=SALES, key="2024")
BUILT_BY = RunRow(
    run=FIRST,
    started_at=sample_time(day=1, minute=0),
    ended_at=sample_time(day=1, minute=5),
    git_sha=COMMIT,
    git_dirty=False,
    image_digest=None,
    outcome=RunOutcome.SUCCEEDED,
)
# Today's code, which is not the code readers see
NEW_CODE = AssetHashes(
    code_hash=synthetic_hash(label="new code"),
    config_hash=SEEN.config_hash,
    environment_hash=SEEN.environment_hash,
)
DIFFERS = Comparison(
    asset=SALES,
    key="2024",
    run=SECOND,
    data_id=DataId(synthetic_hash(label="new")),
    published=PUBLISHED,
    rebuilt=synthetic_content(label="rebuilt"),
    same_inputs=True,
    rows_before=None,
    rows_after=None,
    columns=(),
)
OLD = Golden(content={"2024": synthetic_hash(label="old fixture")})
NEW = Golden(content={"2024": synthetic_hash(label="new fixture")})


def _undeclared(
    *, hashes: AssetHashes, runs: tuple[RunRow, ...], goldens: FixedGoldens
) -> str | None:
    return undeclared(
        asset=SALES,
        differing=[DIFFERS],
        hashes=hashes,
        versions=[SEEN],
        runs=runs,
        goldens=goldens,
    )


def test_a_golden_changed_since_the_code_readers_see_declares_the_change() -> None:
    goldens = FixedGoldens(now_held={SALES: NEW}, commits={COMMIT: {SALES: OLD}})

    assert _undeclared(hashes=NEW_CODE, runs=(BUILT_BY,), goldens=goldens) is None


def test_a_golden_unchanged_since_then_declares_nothing() -> None:
    goldens = FixedGoldens(now_held={SALES: OLD}, commits={COMMIT: {SALES: OLD}})

    why = _undeclared(hashes=NEW_CODE, runs=(BUILT_BY,), goldens=goldens)

    assert why == (
        f"examples/{SALES}/golden.toml is unchanged since commit {COMMIT},"
        " which built what readers see"
    )


def test_a_change_of_data_alone_needs_no_declaring() -> None:
    # Readers see content today's code built, so only its data moved
    same = AssetHashes(
        code_hash=SEEN.code_hash,
        config_hash=SEEN.config_hash,
        environment_hash=SEEN.environment_hash,
    )
    goldens = FixedGoldens(now_held={}, commits={})

    assert _undeclared(hashes=same, runs=(), goldens=goldens) is None


def test_content_no_recorded_run_built_is_not_declared() -> None:
    goldens = FixedGoldens(now_held={SALES: NEW}, commits={COMMIT: {SALES: OLD}})

    why = _undeclared(hashes=NEW_CODE, runs=(), goldens=goldens)

    assert why is not None
    assert f"no run that built what readers see of {SALES} 2024" in why


def test_a_commit_the_checkout_cannot_read_is_not_declared() -> None:
    goldens = FixedGoldens(now_held={SALES: NEW}, commits={})

    why = _undeclared(hashes=NEW_CODE, runs=(BUILT_BY,), goldens=goldens)

    assert why == f"commit {COMMIT} is not in the checkout"


def _unchanged(*, runs: tuple[RunRow, ...], goldens: FixedGoldens) -> bool:
    return unchanged(
        asset=SALES,
        changed=[SEEN_2024],
        snapshot={SEEN_2024: PUBLISHED},
        versions=[SEEN],
        runs=runs,
        goldens=goldens,
    )


def test_a_golden_unchanged_since_the_code_readers_see_says_nothing_changed() -> None:
    goldens = FixedGoldens(now_held={SALES: OLD}, commits={COMMIT: {SALES: OLD}})

    assert _unchanged(runs=(BUILT_BY,), goldens=goldens)


@pytest.mark.parametrize(
    ("runs", "goldens"),
    [
        pytest.param(
            (BUILT_BY,),
            FixedGoldens(now_held={SALES: NEW}, commits={COMMIT: {SALES: OLD}}),
            id="changed since",
        ),
        pytest.param(
            (),
            FixedGoldens(now_held={SALES: OLD}, commits={COMMIT: {SALES: OLD}}),
            id="no run recorded",
        ),
        pytest.param(
            (BUILT_BY,),
            FixedGoldens(now_held={SALES: OLD}, commits={}),
            id="commit not in the checkout",
        ),
    ],
)
def test_goldens_changed_or_not_known_do_not_say_nothing_changed(
    runs: tuple[RunRow, ...], goldens: FixedGoldens
) -> None:
    assert not _unchanged(runs=runs, goldens=goldens)

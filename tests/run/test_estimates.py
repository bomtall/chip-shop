from datetime import timedelta

from fryer.core.data_id import DataIdParts, data_id
from fryer.core.ids import ContentHash
from fryer.core.keys import ExpectedKey
from fryer.run.estimates import Cost, estimate
from fryer.run.planner import Holdings
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import (
    StepAction,
    StepOutcome,
    StepRow,
    VersionRow,
    VersionStatus,
)
from tests.run.test_attempts import FIRST, SECOND, step_row
from tests.store.sample_export import synthetic_hash

RAW = "raw.example.sales"
SALES = "example.sales"
YEARS = ("2021", "2022", "2023", "2024", "2025")
NOTHING = Cost(bytes=None, duration=None, spend_gbp=None)


def _took(*, step: StepRow, took: timedelta | None, written: int) -> StepRow:
    return step.model_copy(
        update={
            "ended_at": None if took is None else step.started_at + took,
            "bytes_written": written,
            "spend_gbp": 0.25,
        }
    )


def _estimate(
    *,
    refs: list[KeyRef],
    snapshot: dict[KeyRef, ContentHash],
    versions: tuple[VersionRow, ...],
    steps: tuple[StepRow, ...],
) -> dict[KeyRef, Cost]:
    return estimate(
        refs=refs,
        expected={
            asset: tuple(ExpectedKey(key=year, reads={}) for year in YEARS)
            for asset in (RAW, SALES)
        },
        holdings=Holdings(snapshot=snapshot, versions=versions, steps=steps),
    )


def version_row(*, key: str, content: ContentHash, size: int) -> VersionRow:
    parts = DataIdParts(
        code_hash=synthetic_hash(label="code"),
        config_hash=synthetic_hash(label="config"),
        environment_hash=synthetic_hash(label="environment"),
        inputs_hash=synthetic_hash(label=f"inputs {key}"),
    )
    return VersionRow(
        run=FIRST,
        asset=SALES,
        key=key,
        content_hash=content,
        data_id=data_id(parts=parts),
        **parts.model_dump(),
        bytes=size,
        status=VersionStatus.PUBLISHED,
    )


def synthetic_content(*, label: str) -> ContentHash:
    return ContentHash(synthetic_hash(label=label))


def test_a_raw_key_takes_what_its_last_good_fetch_wrote() -> None:
    ref = KeyRef(asset=RAW, key="2024")
    steps = (
        _took(
            step=step_row(
                run=SECOND,
                action=StepAction.FETCH,
                asset=RAW,
                key="2024",
                outcome=StepOutcome.SUCCEEDED,
            ),
            took=timedelta(minutes=3),
            written=300,
        ),
        _took(
            step=step_row(
                run=FIRST,
                action=StepAction.FETCH,
                asset=RAW,
                key="2024",
                outcome=StepOutcome.SUCCEEDED,
            ),
            took=timedelta(minutes=1),
            written=100,
        ),
        # A fetch that failed wrote what is not worth counting
        _took(
            step=step_row(
                run=SECOND,
                action=StepAction.FETCH,
                asset=RAW,
                key="2024",
                outcome=StepOutcome.FAILED,
            ),
            took=timedelta(minutes=2),
            written=7,
        ),
    )

    costs = _estimate(refs=[ref], snapshot={}, versions=(), steps=steps)

    # Its duration and spend are its whole last attempt's, the failure too
    assert costs == {ref: Cost(bytes=300, duration=timedelta(minutes=5), spend_gbp=0.5)}


def test_a_table_key_takes_the_size_of_what_readers_see_else_its_last() -> None:
    seen = synthetic_content(label="seen")
    versions = (
        version_row(key="2024", content=synthetic_content(label="older"), size=10),
        version_row(key="2024", content=seen, size=20),
        version_row(key="2024", content=synthetic_content(label="since"), size=30),
        version_row(key="2025", content=synthetic_content(label="first"), size=40),
        version_row(key="2025", content=synthetic_content(label="last"), size=50),
    )
    refs = [KeyRef(asset=SALES, key=key) for key in ("2024", "2025")]

    costs = _estimate(
        refs=refs,
        snapshot={refs[0]: seen},
        versions=versions,
        steps=(),
    )

    assert [costs[ref].bytes for ref in refs] == [20, 50]


def test_a_key_never_worked_takes_what_its_nearest_neighbour_took() -> None:
    steps = tuple(
        _took(
            step=step_row(
                run=FIRST,
                action=StepAction.FETCH,
                asset=RAW,
                key=key,
                outcome=StepOutcome.SUCCEEDED,
            ),
            took=timedelta(minutes=1),
            written=size,
        )
        for key, size in (("2021", 100), ("2023", 300), ("2025", 500))
    )
    refs = [KeyRef(asset=RAW, key=key) for key in ("2022", "2024")]

    costs = _estimate(refs=refs, snapshot={}, versions=(), steps=steps)

    # Each lies between two, and the newer is the likelier
    assert [costs[ref].bytes for ref in refs] == [300, 500]
    assert costs[refs[0]].duration == timedelta(minutes=1)


def test_a_key_with_no_neighbour_on_record_has_no_estimate() -> None:
    # Another asset's sizes say nothing of this one's
    steps = (
        _took(
            step=step_row(
                run=FIRST,
                action=StepAction.FETCH,
                asset=RAW,
                key="2024",
                outcome=StepOutcome.SUCCEEDED,
            ),
            took=timedelta(minutes=1),
            written=100,
        ),
    )
    ref = KeyRef(asset=SALES, key="2025")

    costs = _estimate(refs=[ref], snapshot={}, versions=(), steps=steps)

    assert costs == {ref: NOTHING}


def test_steps_left_open_tell_no_duration() -> None:
    # Cut short mid-build, so neither step ended
    steps = tuple(
        _took(
            step=step_row(
                run=FIRST,
                action=action,
                asset=SALES,
                key="2025",
                outcome=StepOutcome.FAILED,
            ),
            took=None,
            written=0,
        )
        for action in (StepAction.BUILD, StepAction.PROFILE)
    )
    ref = KeyRef(asset=SALES, key="2025")

    costs = _estimate(refs=[ref], snapshot={}, versions=(), steps=steps)

    assert costs == {ref: Cost(bytes=None, duration=None, spend_gbp=0.5)}

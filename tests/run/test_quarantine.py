from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from fryer.core.keys import ExpectedKey
from fryer.run.output import Built, Held, KeyState
from fryer.run.planner import Holdings, plan
from fryer.run.quarantine import QuarantineError, judge_download
from fryer.store.disk import DiskStore
from fryer.store.fetch_record import Download, record_fetch
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import StepAction, StepOutcome
from fryer.validate.validator import ValidatorName
from tests.examples.golden import declaration, fixtures
from tests.run.test_attempts import FIRST, SECOND, step_row

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.ids import RunId
    from fryer.run.quarantine import RawJudgement
    from fryer.store.ledger_export import FetchRow

ASSET = "land_registry.price_paid"
RAW_2024 = KeyRef(asset=f"raw.{ASSET}", key="2024")
FETCHED_AT = datetime(2026, 11, 1, 2, 0, tzinfo=UTC)
CODE_HASH = "c" * 64
# What a server can send under the type it was asked for
ERROR_PAGE = b"<!DOCTYPE html><html><body>Service Unavailable</body></html>\n"


def _good() -> bytes:
    return fixtures(asset=ASSET)["2024"].read_bytes()


def _fetched(*, store: DiskStore, run: RunId, data: bytes, into: Path) -> FetchRow:
    # A download as a fetch leaves it, then stored and recorded
    path = into / f"download-{run}"
    path.write_bytes(data)
    download = Download(
        path=path,
        url="https://data.example.org/pp-2024.csv",
        final_url="https://data.example.org/pp-2024.csv",
        fetched_at=FETCHED_AT,
        etag=None,
        last_modified=None,
    )
    return record_fetch(
        store=store, run=run, ref=RAW_2024, download=download, code_hash=CODE_HASH
    )


def _judged(
    *, store: DiskStore, fetch: FetchRow, published: FetchRow | None
) -> RawJudgement:
    return judge_download(
        declaration=declaration(asset=ASSET),
        store=store,
        fetch=fetch,
        published=None if published is None else published.content_hash,
    )


def _failed_names(*, judgement: RawJudgement) -> set[ValidatorName]:
    return {check.validator for check in judgement.failed()}


def test_a_good_download_may_be_published_and_built_from(tmp_path: Path) -> None:
    store = DiskStore(location=tmp_path / "store")
    fetch = _fetched(store=store, run=FIRST, data=_good(), into=tmp_path)

    judgement = _judged(store=store, fetch=fetch, published=None)

    assert judgement.failed() == ()
    assert judgement.cleared_content() == fetch.content_hash
    assert judgement.result() == Built(
        asset=RAW_2024.asset,
        key=RAW_2024.key,
        outcome=StepOutcome.SUCCEEDED,
        content_hash=fetch.content_hash,
    )


def test_a_bad_download_is_kept_but_never_built_from(tmp_path: Path) -> None:
    store = DiskStore(location=tmp_path / "store")
    fetch = _fetched(store=store, run=FIRST, data=ERROR_PAGE, into=tmp_path)

    judgement = _judged(store=store, fetch=fetch, published=None)

    # Kept as evidence, in the raw store, under its own content hash
    with store.open_raw(content=fetch.content_hash) as stream:
        assert stream.read() == ERROR_PAGE
    assert _failed_names(judgement=judgement) == {
        ValidatorName.RAW_NOT_HTML,
        ValidatorName.RAW_FIELD_COUNT,
    }
    with pytest.raises(QuarantineError) as raised:
        judgement.cleared_content()
    assert (
        f"raw.{ASSET} 2024 is quarantined: its bytes are kept as {fetch.content_hash},"
        " but they failed raw_not_html, raw_field_count, so they are neither"
        " published nor built from"
    ) in str(raised.value)


def test_a_quarantined_download_is_held_with_the_checks_it_failed(
    tmp_path: Path,
) -> None:
    store = DiskStore(location=tmp_path / "store")
    fetch = _fetched(store=store, run=FIRST, data=ERROR_PAGE, into=tmp_path)

    judgement = _judged(store=store, fetch=fetch, published=None)

    assert judgement.result() == Held(
        asset=RAW_2024.asset,
        key=RAW_2024.key,
        outcome=StepOutcome.HELD,
        content_hash=fetch.content_hash,
        failed_checks=judgement.failed(),
    )


def test_every_check_is_recorded_against_the_raw_content(tmp_path: Path) -> None:
    store = DiskStore(location=tmp_path / "store")
    fetch = _fetched(store=store, run=FIRST, data=ERROR_PAGE, into=tmp_path)

    rows = _judged(store=store, fetch=fetch, published=None).check_rows(run=FIRST)

    assert [row.validator for row in rows] == [
        ValidatorName.RAW_NOT_EMPTY,
        ValidatorName.RAW_SIZE_CHANGE,
        ValidatorName.RAW_NOT_HTML,
        ValidatorName.RAW_FIELD_COUNT,
    ]
    assert {(row.run, row.asset, row.key, row.content_hash) for row in rows} == {
        (FIRST, RAW_2024.asset, RAW_2024.key, fetch.content_hash)
    }
    assert [row.passed for row in rows] == [True, True, False, False]
    assert rows[2].measured == "an HTML page"


def test_a_download_much_smaller_than_what_readers_see_is_held(
    tmp_path: Path,
) -> None:
    # Whole rows, so only its size gives it away: cut off between two rows
    store = DiskStore(location=tmp_path / "store")
    good = _good()
    published = _fetched(store=store, run=FIRST, data=good, into=tmp_path)
    first_row = good[: good.index(b"\n") + 1]
    fetch = _fetched(store=store, run=SECOND, data=first_row, into=tmp_path)

    judgement = _judged(store=store, fetch=fetch, published=published)

    assert _failed_names(judgement=judgement) == {ValidatorName.RAW_SIZE_CHANGE}
    assert f"of the {len(good)} published" in judgement.failed()[0].expected


def test_the_same_bytes_again_are_judged_against_what_readers_see(
    tmp_path: Path,
) -> None:
    store = DiskStore(location=tmp_path / "store")
    published = _fetched(store=store, run=FIRST, data=_good(), into=tmp_path)
    fetch = _fetched(store=store, run=SECOND, data=_good(), into=tmp_path)

    judgement = _judged(store=store, fetch=fetch, published=published)

    assert judgement.cleared_content() == published.content_hash


def test_a_quarantined_raw_key_is_retried_and_left_unpublished() -> None:
    # Held, as the run records a quarantine, and not in the snapshot, since
    # only cleared content is published: the planner fetches it again
    steps = (
        step_row(
            run=FIRST,
            action=StepAction.VALIDATE,
            asset=RAW_2024.asset,
            key=RAW_2024.key,
            outcome=StepOutcome.HELD,
        ),
    )

    planned = plan(
        planned_at=FETCHED_AT,
        expected={RAW_2024.asset: (ExpectedKey(key=RAW_2024.key, reads={}),)},
        hashes={},
        holdings=Holdings(snapshot={}, versions=(), steps=steps),
        unoffered=frozenset(),
        changed={},
    )

    assert [key.state for key in planned.keys] == [KeyState.FAILED]
    assert "was held" in planned.keys[0].reason


def test_a_fetch_is_judged_by_its_own_source(tmp_path: Path) -> None:
    store = DiskStore(location=tmp_path / "store")
    fetch = _fetched(store=store, run=FIRST, data=_good(), into=tmp_path)
    other = fetch.model_copy(update={"asset": "raw.example.sales"})

    with pytest.raises(QuarantineError) as raised:
        _judged(store=store, fetch=other, published=None)

    assert f"a fetch of raw.example.sales is not judged as raw.{ASSET}" in str(
        raised.value
    )

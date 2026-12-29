from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import RAW_PREFIX
from fryer.core.graph import Graph, load_graph
from fryer.core.ids import ContentHash, RunId
from fryer.core.keys import ExpectedKey
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from fryer.fetch.probed import Probed
from fryer.run.probing import Probes, probe_held, stale_reason, unchanged
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import (
    CheckRow,
    FetchRow,
    ProbeOutcome,
    ProbeRow,
    SnapshotEntryRow,
)
from fryer.validate.validator import ValidatorName
from tests.fetch.local import CSV, START, Reply, Routes, mock_transport, sleeper
from tests.run.test_attempts import FIRST, SECOND, THIRD
from tests.store.sample_export import synthetic_hash

if TYPE_CHECKING:
    from pathlib import Path

SALES = "example.sales"
RAW = f"{RAW_PREFIX}{SALES}"
HOST = "files.example.test"
WHEN = datetime(2026, 10, 30, 9, 0, tzinfo=UTC)
LATER = datetime(2026, 11, 30, 9, 0, tzinfo=UTC)
SIZE = 2_048
OLD = ContentHash(synthetic_hash(label="old"))
NEW = ContentHash(synthetic_hash(label="new"))
FOURTH, FIFTH = RunId("synthetic-run-4"), RunId("synthetic-run-5")
DECLARATION = f"""name = "{SALES}"
description = "Synthetic sales, one file per year."
licence = "OGL-3.0"
attribution = "Synthetic test data"

[source]
fetch = "http_file"
url = "https://{HOST}/sales-{{key}}.csv"
hosts = ["{HOST}"]
terms = "Synthetic test data"
obey_robots = false
params = {{ media_type = "{CSV}" }}

[keys]
kind = "static"
values = ["2024", "2025"]

[table]
primary_key = ["id"]

[table.columns.id]
dtype = "str"
"""


def _fetch(*, run: RunId, content: ContentHash) -> FetchRow:
    return FetchRow(
        run=run,
        asset=RAW,
        key="2024",
        url=f"https://{HOST}/sales-2024.csv",
        final_url=f"https://{HOST}/sales-2024.csv",
        fetched_at=WHEN,
        etag='"v1"',
        last_modified=WHEN,
        content_hash=content,
        bytes=SIZE,
        code_hash=synthetic_hash(label="fetch code"),
    )


def _check(*, fetch: FetchRow, passed: bool) -> CheckRow:
    return CheckRow(
        run=fetch.run,
        asset=fetch.asset,
        key=fetch.key,
        content_hash=fetch.content_hash,
        validator=ValidatorName.RAW_NOT_EMPTY,
        column_name=None,
        passed=passed,
        measured=None,
        expected="some bytes",
    )


def _entry(*, run: RunId, content: ContentHash) -> SnapshotEntryRow:
    return SnapshotEntryRow(run=run, asset=RAW, key="2024", content_hash=content)


FETCHED = _fetch(run=FIRST, content=OLD)
SAME = Probed(
    url=FETCHED.url,
    etag='"v1"',
    last_modified=WHEN,
    size=SIZE,
)


@pytest.mark.parametrize(
    ("probed", "why"),
    [
        (
            SAME.model_copy(update={"etag": '"v2"'}),
            f"the source changed since run {FIRST} fetched it: its ETag changed",
        ),
        (
            SAME.model_copy(update={"last_modified": LATER, "size": SIZE + 1}),
            (
                f"the source changed since run {FIRST} fetched it: "
                "its Last-Modified, size changed"
            ),
        ),
        (
            SAME.model_copy(update={"etag": None, "last_modified": None, "size": None}),
            (
                "the source sends no ETag, Last-Modified or size to compare, so it"
                " is fetched again to be hashed"
            ),
        ),
        (
            # Republished under a new item, a file alike by every marker is
            # still another file
            SAME.model_copy(update={"url": f"https://{HOST}/sales-2024-again.csv"}),
            (
                f"its file moved since run {FIRST} fetched it, from"
                f" https://{HOST}/sales-2024.csv to"
                f" https://{HOST}/sales-2024-again.csv"
            ),
        ),
    ],
    ids=[
        "a new ETag",
        "a later date and a new size",
        "nothing to compare",
        "a file moved",
    ],
)
def test_a_source_that_changed_or_cannot_tell_is_stale(
    probed: Probed, why: str
) -> None:
    assert (
        stale_reason(
            probed=probed,
            fetches=[FETCHED],
            held=OLD,
            checks=[],
            entries=[],
            rollbacks=frozenset(),
        )
        == why
    )
    assert not unchanged(probed=probed, fetch=FETCHED)


@pytest.mark.parametrize(
    "probed",
    [
        SAME,
        # Only what both sides give is compared
        SAME.model_copy(update={"etag": None, "last_modified": None}),
    ],
    ids=["every marker", "the size alone"],
)
def test_a_source_as_last_fetched_is_not_stale(probed: Probed) -> None:
    assert (
        stale_reason(
            probed=probed,
            fetches=[FETCHED],
            held=OLD,
            checks=[],
            entries=[],
            rollbacks=frozenset(),
        )
        is None
    )
    assert unchanged(probed=probed, fetch=FETCHED)


def test_a_key_with_no_fetch_on_record_is_stale() -> None:
    assert stale_reason(
        probed=SAME,
        fetches=[],
        held=OLD,
        checks=[],
        entries=[],
        rollbacks=frozenset(),
    ) == ("no fetch of it is on record to compare the source with")


def test_it_is_compared_with_the_newest_fetch() -> None:
    older = FETCHED.model_copy(update={"etag": '"v0"'})

    assert stale_reason(
        probed=SAME,
        fetches=[older, FETCHED],
        held=OLD,
        checks=[],
        entries=[],
        rollbacks=frozenset(),
    ) is (None)


def test_a_fetch_a_killed_run_left_unpublished_is_stale_to_be_taken_up() -> None:
    newer = _fetch(run=SECOND, content=NEW)

    why = stale_reason(
        probed=SAME,
        fetches=[FETCHED, newer],
        held=OLD,
        checks=[_check(fetch=newer, passed=True)],
        entries=[_entry(run=FIRST, content=OLD)],
        rollbacks=frozenset(),
    )

    assert why == f"fetched again by run {SECOND}, which did not publish it"


def test_content_a_newer_fetch_replaced_was_not_withdrawn_by_a_rollback() -> None:
    # Published, replaced by what the source sent next, then sent again and
    # left unpublished: no rollback ran, so none is named
    first = _fetch(run=FIRST, content=NEW)
    second = _fetch(run=SECOND, content=OLD)
    third = _fetch(run=THIRD, content=NEW)

    why = stale_reason(
        probed=SAME,
        fetches=[first, second, third],
        held=OLD,
        checks=[_check(fetch=third, passed=True)],
        entries=[_entry(run=FIRST, content=NEW), _entry(run=SECOND, content=OLD)],
        rollbacks=frozenset(),
    )

    assert why == f"fetched again by run {THIRD}, which did not publish it"


def test_a_fetch_a_rollback_withdrew_is_stale_to_be_taken_up_and_says_so() -> None:
    newer = _fetch(run=SECOND, content=NEW)

    why = stale_reason(
        probed=SAME,
        fetches=[FETCHED, newer],
        held=OLD,
        checks=[_check(fetch=newer, passed=True)],
        # Withdrawn, taken up again, and withdrawn again: the last rollback says
        entries=[
            _entry(run=FIRST, content=OLD),
            _entry(run=SECOND, content=NEW),
            _entry(run=THIRD, content=OLD),
            _entry(run=FOURTH, content=NEW),
            _entry(run=FIFTH, content=OLD),
        ],
        rollbacks=frozenset({THIRD, FIFTH}),
    )

    assert why == (
        f"withdrawn by rollback {FIFTH}, though the source still offers what run"
        f" {SECOND} fetched, so it is taken up again"
    )


def test_a_held_download_the_source_still_offers_is_not_fetched_again() -> None:
    # Fetched again it would only be held again: readers keep what they see
    newer = _fetch(run=SECOND, content=NEW)

    why = stale_reason(
        probed=SAME,
        fetches=[FETCHED, newer],
        held=OLD,
        checks=[_check(fetch=newer, passed=False)],
        entries=[],
        rollbacks=frozenset(),
    )

    assert why is None


def _graph(*, tmp_path: Path) -> Graph:
    (tmp_path / f"{SALES}.toml").write_text(DECLARATION, encoding="utf-8")
    return load_graph(directory=tmp_path)


EXPECTED = {
    RAW: tuple(ExpectedKey(key=year, reads={}) for year in ("2024", "2025")),
    SALES: tuple(
        ExpectedKey(key=year, reads={RAW: (year,)}) for year in ("2024", "2025")
    ),
}


def _probe_held(
    *, tmp_path: Path, routes: Routes, snapshot: dict[KeyRef, ContentHash]
) -> Probes:
    sleep = sleeper()
    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return probe_held(
            run=FOURTH,
            clock=sleep.clock,
            client=client,
            graph=_graph(tmp_path=tmp_path),
            expected=EXPECTED,
            snapshot=snapshot,
            listed={},
            fetches=(FETCHED,),
            checks=(),
            entries=(),
            steps=(),
        )


def test_only_raw_readers_see_is_asked_after(tmp_path: Path) -> None:
    url = f"https://{HOST}/sales-2024.csv"
    said = Reply(
        status=200,
        headers={"content-type": CSV, "etag": '"v2"', "content-length": str(SIZE)},
    )
    routes = Routes(replies={url: [said]})
    held = KeyRef(asset=RAW, key="2024")

    probes = _probe_held(
        tmp_path=tmp_path,
        routes=routes,
        snapshot={held: OLD, KeyRef(asset=SALES, key="2024"): NEW},
    )

    assert [(seen.method, seen.at) for seen in routes.seen] == [("HEAD", url)]
    assert probes.heads == {
        held: Probed(url=url, etag='"v2"', last_modified=None, size=SIZE)
    }
    assert probes.stale == {
        held: f"the source changed since run {FIRST} fetched it: its ETag changed"
    }
    assert probes.rows == (
        ProbeRow(
            run=FOURTH,
            asset=RAW,
            key="2024",
            probed_at=START,
            outcome=ProbeOutcome.STALE,
            url=url,
            etag='"v2"',
            last_modified=None,
            size=SIZE,
            reason=probes.stale[held],
        ),
    )


def test_a_source_as_last_fetched_is_recorded_unchanged(tmp_path: Path) -> None:
    url = f"https://{HOST}/sales-2024.csv"
    said = Reply(
        status=200,
        headers={"content-type": CSV, "etag": '"v1"', "content-length": str(SIZE)},
    )
    held = KeyRef(asset=RAW, key="2024")

    probes = _probe_held(
        tmp_path=tmp_path,
        routes=Routes(replies={url: [said]}),
        snapshot={held: OLD},
    )

    assert probes.stale == {}
    assert [(row.outcome, row.etag, row.reason) for row in probes.rows] == [
        (ProbeOutcome.UNCHANGED, '"v1"', None)
    ]


def test_a_source_that_cannot_be_asked_is_fetched_again(tmp_path: Path) -> None:
    held = KeyRef(asset=RAW, key="2024")

    probes = _probe_held(
        tmp_path=tmp_path, routes=Routes(replies={}), snapshot={held: OLD}
    )

    assert probes.heads == {}
    assert probes.stale[held].startswith(
        "the source could not be asked whether it changed, so it is fetched again: "
    )
    assert "answered 404" in probes.stale[held]
    assert probes.rows == (
        ProbeRow(
            run=FOURTH,
            asset=RAW,
            key="2024",
            probed_at=START,
            outcome=ProbeOutcome.FAILED,
            url=None,
            etag=None,
            last_modified=None,
            size=None,
            reason=probes.stale[held],
        ),
    )


def test_nothing_held_is_nothing_asked(tmp_path: Path) -> None:
    routes = Routes(replies={})

    probes = _probe_held(tmp_path=tmp_path, routes=routes, snapshot={})

    assert probes == Probes(heads={}, stale={}, rows=())
    assert routes.seen == []

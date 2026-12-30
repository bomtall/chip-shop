import html
from typing import TYPE_CHECKING

from fryer.store.exported import exported
from fryer.store.ledger_export import StepAction
from fryer.ui.sources import sources
from fryer.ui.sources_page import probe_line, probe_saw, row, section, sources_page
from tests.run.sample_output import THIRD
from tests.store.sample_export import RAW, RAW_2024
from tests.ui.space import Page, page_text, read, sample_space
from tests.ui.test_sources import CHANGED_ETAG, DOWN, step, third_run

if TYPE_CHECKING:
    from pathlib import Path

    import pytest


def test_the_page_shows_every_source_with_its_last_probe_and_change(
    tmp_path: Path,
) -> None:
    root = sample_space(folder=tmp_path)
    text = read(drawn=sources_page(root=root))

    (source,) = sources(exported=exported(root=root))
    assert RAW in text
    assert "2026-11-02T02:01:00Z, run sample-run-2, succeeded" in text
    for key in source.keys:
        assert key.newest is not None
        assert key.newest.content_hash[:12] in text
        assert f"{key.newest.bytes:,}" in text


def test_a_key_row_says_what_was_fetched_and_when_its_content_changed(
    tmp_path: Path,
) -> None:
    known = third_run(known=exported(root=sample_space(folder=tmp_path)))
    _, raw = sources(exported=known)

    k2024, _ = raw.keys

    assert row(key=k2024) == (
        "2024",
        "2026-11-03T02:03:00Z, run sample-run-3",
        '"etag-2024, again"',
        "—",
        "150,000,000",
        RAW_2024[:12],
        (
            '2026-11-03T02:01:00Z, run sample-run-3, stale: ETag "etag-2024, again",'
            f" Last-Modified —, bytes 150,000,000; {CHANGED_ETAG}"
        ),
        "2026-11-01T02:03:00Z, run sample-run-1",
        RAW_2024[:12],
        "—",
    )


def test_a_failing_source_shows_its_failures_and_when_it_is_tried_again(
    tmp_path: Path,
) -> None:
    known = third_run(known=exported(root=sample_space(folder=tmp_path)))
    down, _ = sources(exported=known)

    text = html.unescape(section(source=down))

    assert f"## <code>{DOWN}</code>" in text
    assert "From —. Last probe: never." in text
    assert (
        "<td>2026</td>" + "<td>—</td>" * 8 + "<td>2 in a row, the last failed at"
        " fetch in run sample-run-2: the source answered 503; tried again from"
        " 2026-11-02T04:01:00Z</td>"
    ) in text


def test_a_key_whose_source_could_not_be_asked_says_why(tmp_path: Path) -> None:
    (source,) = sources(exported=exported(root=sample_space(folder=tmp_path)))
    _, k2025 = source.keys

    assert probe_saw(probe=k2025.probed) == (
        "2026-11-02T02:01:00Z, run sample-run-2, failed; the source could not be"
        " asked whether it changed, so it is fetched again: example.com answered 503"
    )


def test_a_key_no_probe_asked_after_shows_none(tmp_path: Path) -> None:
    known = exported(root=sample_space(folder=tmp_path))
    (source,) = sources(exported=known.model_copy(update={"probes": ()}))

    assert {row(key=each)[6] for each in source.keys} == {"—"}


def test_a_probe_that_failed_says_why() -> None:
    probe = step(run=THIRD, action=StepAction.PROBE, asset=DOWN, day=3)

    assert probe_line(probe=probe) == (
        "2026-11-03T02:01:00Z, run sample-run-3, failed: the source answered 503"
    )


def test_the_page_of_a_space_nothing_was_fetched_in_says_so(tmp_path: Path) -> None:
    text = sources_page(root=tmp_path / "open").text

    assert "No source has been fetched from yet" in text


def test_the_console_page_shows_the_sources_of_the_tree_it_is_given(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = page_text(
        page=Page.SOURCES, root=sample_space(folder=tmp_path), monkeypatch=monkeypatch
    )

    assert RAW in text

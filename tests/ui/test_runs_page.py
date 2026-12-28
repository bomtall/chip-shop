from datetime import timedelta
from typing import TYPE_CHECKING

from fryer.store.exported import exported
from fryer.ui.html import html_table
from fryer.ui.runs import last_runs
from fryer.ui.runs_page import commit, runs_page, runs_table, steps_table, took
from tests.store.sample_export import GIT_SHA, sample_time
from tests.ui.runs import ERROR, HELD, IDLE, KILLED, RUNS, STEPS
from tests.ui.space import Page, exported_space, page_text

if TYPE_CHECKING:
    from pathlib import Path

    import pytest

STARTED = sample_time(day=1, minute=0)


def _space(*, folder: Path) -> Path:
    # As the last night exported it, so the killed one is among its runs
    return exported_space(folder=folder, rows=[*RUNS, *STEPS], run=IDLE)


def test_the_page_shows_the_last_runs_with_their_outcomes_and_timings(
    tmp_path: Path,
) -> None:
    root = _space(folder=tmp_path)
    text = runs_page(root=root).text

    assert text.index(IDLE) < text.index(KILLED) < text.index(HELD)
    short = GIT_SHA[:12]
    assert runs_table(runs=last_runs(exported=exported(root=root), count=3)) == (
        html_table(
            header=("Run", "Outcome", "Started", "Took", "Keys", "Steps", "Commit"),
            rows=[
                (
                    IDLE,
                    "succeeded",
                    "2026-11-03T02:00:00Z",
                    "4.0 s",
                    "0",
                    "0",
                    f"{short}, with uncommitted changes",
                ),
                (
                    KILLED,
                    "interrupted",
                    "2026-11-02T02:00:00Z",
                    "not ended",
                    "1",
                    "1",
                    short,
                ),
                (HELD, "held", "2026-11-01T02:00:00Z", "180.0 s", "2", "4", short),
            ],
        )
    )


def test_the_page_shows_each_step_of_a_run_with_its_key_and_timing(
    tmp_path: Path,
) -> None:
    text = runs_page(root=_space(folder=tmp_path)).text

    assert steps_table(steps=STEPS[4:]) in text
    assert "No steps recorded." in text
    assert steps_table(steps=STEPS[4:]) == html_table(
        header=(
            "Action",
            "Asset",
            "Key",
            "Outcome",
            "Started",
            "Took",
            "Bytes written",
            "Error",
        ),
        rows=[
            (
                "fetch",
                "raw.land_registry.price_paid",
                "2025",
                "failed",
                "2026-11-02T02:01:00Z",
                "2.5 s",
                "1,234,567",
                ERROR,
            )
        ],
    )


def test_the_page_of_a_space_no_run_exported_in_says_so(tmp_path: Path) -> None:
    text = runs_page(root=tmp_path / "open").text

    assert "No run has been exported yet" in text


def test_a_time_taken_is_in_seconds_and_an_unended_one_says_so() -> None:
    assert took(started_at=STARTED, ended_at=STARTED + timedelta(hours=2)) == (
        "7,200.0 s"
    )
    assert took(started_at=STARTED, ended_at=None) == "not ended"


def test_a_commit_built_from_uncommitted_code_says_so() -> None:
    held, _, idle = RUNS

    assert commit(run=held) == GIT_SHA[:12]
    assert commit(run=idle) == f"{GIT_SHA[:12]}, with uncommitted changes"


def test_the_console_page_shows_the_runs_of_the_tree_it_is_given(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = page_text(
        page=Page.RUNS, root=_space(folder=tmp_path), monkeypatch=monkeypatch
    )

    assert all(each in text for each in (HELD, KILLED, IDLE))

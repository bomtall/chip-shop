from datetime import UTC, datetime

from fryer.core.ids import HEX
from fryer.run.run_id import new_run_id
from fryer.store.files import run_name

STARTED = datetime(2026, 10, 11, 2, 0, 0, 999_999, tzinfo=UTC)


def test_a_run_id_is_the_time_it_started_and_a_short_suffix() -> None:
    run = new_run_id(started_at=STARTED)

    time, _, suffix = run.partition("-")
    assert time == "20261011T020000Z"
    assert len(suffix) == len("4f2a")
    assert set(suffix) <= HEX
    assert run_name(run=run) == run


def test_runs_started_in_the_same_second_are_told_apart() -> None:
    runs = {new_run_id(started_at=STARTED) for _ in range(10)}

    assert len(runs) > 1

from fryer.store.exported import NOTHING, Exported
from fryer.ui.runs import RunHistory, last_runs
from tests.ui.runs import IDLE, KILLED, RUNS, STEPS


def _exported() -> Exported:
    return Exported(
        runs=RUNS,
        steps=STEPS,
        versions=(),
        inputs=(),
        fetches=(),
        snapshot_entries=(),
        checks=(),
        waivers=(),
        probes=(),
    )


def test_the_last_runs_come_newest_first_with_their_steps_and_keys() -> None:
    held, killed, idle = RUNS

    assert last_runs(exported=_exported(), count=3) == (
        RunHistory(run=idle, steps=(), keys=0),
        RunHistory(run=killed, steps=STEPS[4:], keys=1),
        # Its plan step is of no key, and its build and validation of one
        RunHistory(run=held, steps=STEPS[:4], keys=2),
    )


def test_only_the_last_runs_asked_for_are_given() -> None:
    runs = last_runs(exported=_exported(), count=2)

    assert [each.run.run for each in runs] == [IDLE, KILLED]


def test_a_space_no_run_exported_in_has_no_runs() -> None:
    assert last_runs(exported=NOTHING, count=3) == ()

from typing import TYPE_CHECKING, Any, get_args

import pytest
from pydantic import ValidationError

from fryer.run.output import (
    OUTPUTS,
    Command,
    Failed,
    Held,
    HeldKey,
    KeyResult,
    KeyState,
    Output,
    PlannedKey,
    PlanOutput,
    Reproduced,
    RunOutput,
    StatusOutput,
    output_json,
)
from fryer.store.ledger_export import StepOutcome
from tests.run.sample_output import (
    SAMPLES,
    SCHEMAS,
    FileKind,
    expected_text,
    file_path,
    held_check,
    sample_plan,
    sample_run,
    sample_status,
    sample_verify,
)
from tests.store.sample_export import SALES

if TYPE_CHECKING:
    from fryer.core.frozen import FrozenModel

HASH = "0" * 64


def _dumped(*, output: Output) -> dict[str, Any]:
    return output.model_dump(mode="json")


def _check(*, passed: bool) -> dict[str, Any]:
    return {**held_check().model_dump(mode="json"), "passed": passed}


def _refusal(*, model: type[FrozenModel], data: dict[str, Any]) -> str:
    with pytest.raises(ValidationError) as raised:
        model.model_validate(data)
    return str(raised.value)


@pytest.mark.parametrize("kind", list(FileKind))
@pytest.mark.parametrize("command", list(Command))
def test_each_file_is_up_to_date(command: Command, kind: FileKind) -> None:
    path = file_path(command=command, kind=kind)
    stale = (
        f"{path} is out of date: run uv run python -m tests.run.regenerate"
        " and review the diff"
    )

    assert path.read_text(encoding="utf-8") == expected_text(
        command=command, kind=kind
    ), stale


def test_schemas_holds_only_these_files() -> None:
    expected = {
        file_path(command=command, kind=kind).name
        for command in Command
        for kind in FileKind
    }

    assert {path.name for path in SCHEMAS.iterdir()} == expected


@pytest.mark.parametrize("command", list(Command))
def test_each_example_round_trips(command: Command) -> None:
    text = file_path(command=command, kind=FileKind.EXAMPLE).read_text(encoding="utf-8")

    parsed = OUTPUTS[command].model_validate_json(text)

    assert parsed == SAMPLES[command]()
    assert output_json(output=parsed) == text


def test_every_command_has_a_sample() -> None:
    assert set(SAMPLES) == set(Command) == set(OUTPUTS)


def test_the_plan_example_shows_every_state() -> None:
    assert {key.state for key in sample_plan().keys} == set(KeyState)


def test_the_run_example_shows_every_outcome() -> None:
    assert {result.outcome for result in sample_run().results} == set(StepOutcome)


def test_the_verify_example_shows_every_outcome() -> None:
    assert {key.outcome for key in sample_verify().keys} == set(Reproduced)


def test_a_verify_reproduces_only_when_every_key_matched() -> None:
    sample = sample_verify()
    matched = sample.model_copy(update={"keys": sample.keys[:1]})

    assert matched.reproduced()
    assert not sample.reproduced()


def test_each_outcome_has_one_result_class() -> None:
    classes = get_args(get_args(KeyResult)[0])
    outcomes = [get_args(c.model_fields["outcome"].annotation)[0] for c in classes]

    assert sorted(outcomes) == sorted(StepOutcome)


def test_times_are_written_as_utc() -> None:
    assert '"started_at": "2026-11-03T02:00:00Z"' in output_json(output=sample_run())


@pytest.mark.parametrize(
    ("output", "field", "expected"),
    [
        (sample_plan(), "keys", "keys lists land_registry.price_paid 2024 more"),
        (sample_run(), "results", "results lists land_registry.price_paid 2024"),
        (sample_status(), "held", "held lists land_registry.price_paid 2025"),
        (sample_status(), "freshness", "freshness lists land_registry.price_paid"),
    ],
    ids=["plan keys", "run results", "status held", "status freshness"],
)
def test_a_key_listed_twice_is_refused(
    output: PlanOutput | RunOutput | StatusOutput, field: str, expected: str
) -> None:
    data = _dumped(output=output)
    # The entry for the sales asset, written out a second time
    repeat = next(item for item in data[field] if item["asset"] == SALES)
    data[field] = [*data[field], repeat]

    assert expected in _refusal(model=type(output), data=data)


def test_an_asset_held_twice_is_refused() -> None:
    data = _dumped(output=sample_status())
    data["held_assets"] = [*data["held_assets"], data["held_assets"][0]]

    assert "held_assets lists ons.postcode_directory" in _refusal(
        model=StatusOutput, data=data
    )


@pytest.mark.parametrize("model", [Held, HeldKey])
def test_a_hold_lists_only_failed_checks(model: type[Held | HeldKey]) -> None:
    data = {
        "asset": SALES,
        "key": "2025",
        "outcome": "held",
        "run": "sample-run-1",
        "content_hash": HASH,
        "failed_checks": [_check(passed=False), _check(passed=True)],
    }
    data.pop("run" if model is Held else "outcome")

    problems = _refusal(model=model, data=data)

    assert "a hold lists only failed checks, not row_count_bounds" in problems


def test_a_hold_names_at_least_one_check() -> None:
    data = {
        "asset": SALES,
        "key": "2025",
        "outcome": "held",
        "content_hash": HASH,
        "failed_checks": [],
    }

    assert "at least 1 item" in _refusal(model=Held, data=data)


def test_a_failure_says_what_went_wrong() -> None:
    data = {"asset": SALES, "key": "2025", "outcome": "failed", "error": ""}

    assert "at least 1 character" in _refusal(model=Failed, data=data)


@pytest.mark.parametrize(
    ("result", "expected"),
    [
        (
            {"asset": SALES, "key": "2025", "outcome": "nope"},
            "does not match any of the expected tags",
        ),
        (
            {"asset": SALES, "key": "2025", "outcome": "succeeded"},
            "content_hash\n  Field required",
        ),
        (
            {"asset": SALES, "key": "2025", "outcome": "skipped", "content_hash": HASH},
            "content_hash\n  Extra inputs are not permitted",
        ),
    ],
    ids=["unknown outcome", "built without a hash", "skipped with a hash"],
)
def test_each_outcome_takes_its_own_fields(
    result: dict[str, str], expected: str
) -> None:
    data = {**_dumped(output=sample_run()), "results": [result]}

    assert expected in _refusal(model=RunOutput, data=data)


@pytest.mark.parametrize(
    ("field", "value", "expected"),
    [
        ("state", "held", "'missing', 'stale', 'failed', 'unavailable' or 'current'"),
        ("estimated_bytes", -1, "greater than or equal to 0"),
        ("reason", "", "at least 1 character"),
    ],
)
def test_a_bad_planned_key_is_refused(field: str, value: object, expected: str) -> None:
    data = {
        "asset": SALES,
        "key": "2026",
        "state": "missing",
        "reason": "never built",
        "estimated_bytes": None,
        field: value,
    }

    assert expected in _refusal(model=PlannedKey, data=data)


@pytest.mark.parametrize("command", list(Command))
def test_output_from_a_newer_producer_is_refused(command: Command) -> None:
    data = {**_dumped(output=SAMPLES[command]()), "budget": 10}

    assert "budget\n  Extra inputs are not permitted" in _refusal(
        model=OUTPUTS[command], data=data
    )


@pytest.mark.parametrize(
    ("output", "field"),
    [(sample_plan(), "planned_at"), (sample_status(), "checked_at")],
)
def test_a_time_without_a_zone_is_refused(
    output: PlanOutput | StatusOutput, field: str
) -> None:
    data = {**_dumped(output=output), field: "2026-11-04T02:00:00"}

    assert "Input should have timezone info" in _refusal(model=type(output), data=data)


def test_a_space_that_has_never_run_has_no_last_run() -> None:
    data = {**_dumped(output=sample_status()), "last_run": None, "held": []}

    assert StatusOutput.model_validate(data).last_run is None

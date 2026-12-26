from collections import Counter
from enum import StrEnum, auto
from typing import TYPE_CHECKING, Annotated, Literal, Self

from pydantic import AfterValidator, Field, model_validator

from fryer.core.clock import UtcDatetime
from fryer.core.declaration import AssetName, Key
from fryer.core.frozen import FrozenModel
from fryer.core.ids import ContentHash, RunId
from fryer.store.ledger_export import RunRow, StepOutcome
from fryer.validate.validator import Check

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping


class KeyState(StrEnum):
    # The planner's five states; CI and the console read them, so none is removed
    MISSING = auto()
    STALE = auto()
    # The last attempt errored or was held by validation
    FAILED = auto()
    UNAVAILABLE = auto()
    CURRENT = auto()


class PlannedKey(FrozenModel):
    asset: AssetName
    key: Key
    state: KeyState
    # For people, such as "code changed"; a structured cause comes with the planner
    reason: str = Field(min_length=1)
    # None where there is nothing to estimate from, or nothing to do
    estimated_bytes: int | None = Field(ge=0)


class PlanOutput(FrozenModel):
    # Which keys are expected depends on the time, so a plan says when it was true
    planned_at: UtcDatetime
    # Every expected key, current ones too, in the order a run takes them
    keys: tuple[PlannedKey, ...]

    @model_validator(mode="after")
    def _each_key_once(self) -> Self:
        _refuse_repeats(name="keys", refs=map(_ref, self.keys))
        return self


def _all_failed(checks: tuple[Check, ...]) -> tuple[Check, ...]:
    passed = [str(check.validator) for check in checks if check.passed]
    if passed:
        msg = f"a hold lists only failed checks, not {', '.join(passed)}"
        raise ValueError(msg)
    return checks


# The checks that held a key; with its content hash, a waiver's entry but its reason
FailedChecks = Annotated[
    tuple[Check, ...], Field(min_length=1), AfterValidator(_all_failed)
]


class Built(FrozenModel):
    asset: AssetName
    key: Key
    outcome: Literal[StepOutcome.SUCCEEDED]
    content_hash: ContentHash


class Held(FrozenModel):
    asset: AssetName
    key: Key
    outcome: Literal[StepOutcome.HELD]
    # Kept unpublished, so it can be inspected; a waiver names it
    content_hash: ContentHash
    failed_checks: FailedChecks


class Failed(FrozenModel):
    asset: AssetName
    key: Key
    outcome: Literal[StepOutcome.FAILED]
    # As shown to a person
    error: str = Field(min_length=1)


class Skipped(FrozenModel):
    # An upstream key failed or was held this run, so this one was not attempted
    asset: AssetName
    key: Key
    outcome: Literal[StepOutcome.SKIPPED]


# One class per outcome, so the schema says which fields go with which
KeyResult = Annotated[Built | Held | Failed | Skipped, Field(discriminator="outcome")]


class RunOutput(FrozenModel):
    # The same record as the ledger's runs table, so the console reads one vocabulary
    run: RunRow
    # Each key worked on, in the order worked; empty when there was nothing to do
    results: tuple[KeyResult, ...]

    @model_validator(mode="after")
    def _each_key_once(self) -> Self:
        _refuse_repeats(name="results", refs=map(_ref, self.results))
        return self


class HeldKey(FrozenModel):
    # A hold that stands now, perhaps from an earlier run, unlike Held, which is
    # what one run did
    asset: AssetName
    key: Key
    content_hash: ContentHash
    failed_checks: FailedChecks
    # The run that held it
    run: RunId


class HeldAsset(FrozenModel):
    # An asset promotion holds whole: rebuilt to other content than readers see,
    # by a change not declared, so readers keep all of what they see of it
    asset: AssetName
    reason: str = Field(min_length=1)
    # The run that last held it
    run: RunId


class AssetFreshness(FrozenModel):
    # Only assets with something published; the rest show in the plan as missing
    asset: AssetName
    newest_key: Key
    # When a run last published new content for it
    changed_at: UtcDatetime


class StatusOutput(FrozenModel):
    # Freshness is judged against this time
    checked_at: UtcDatetime
    # None in a space that has never run
    last_run: RunRow | None
    held: tuple[HeldKey, ...]
    held_assets: tuple[HeldAsset, ...]
    freshness: tuple[AssetFreshness, ...]

    @model_validator(mode="after")
    def _each_once(self) -> Self:
        _refuse_repeats(name="held", refs=map(_ref, self.held))
        _refuse_repeats(
            name="held_assets", refs=(item.asset for item in self.held_assets)
        )
        _refuse_repeats(name="freshness", refs=(item.asset for item in self.freshness))
        return self


def _ref(item: PlannedKey | Built | Held | Failed | Skipped | HeldKey) -> str:
    # As a person reads it in the message: land_registry.price_paid 2024
    return f"{item.asset} {item.key}"


def _refuse_repeats(*, name: str, refs: Iterable[str]) -> None:
    repeated = [ref for ref, count in Counter(refs).items() if count > 1]
    if repeated:
        msg = f"{name} lists {', '.join(repeated)} more than once"
        raise ValueError(msg)


Output = PlanOutput | RunOutput | StatusOutput


class Command(StrEnum):
    # The commands whose JSON is a contract; each has a schema and an example
    PLAN = auto()
    RUN = auto()
    STATUS = auto()
    BACKFILL = auto()


OUTPUTS: Mapping[Command, type[Output]] = {
    Command.PLAN: PlanOutput,
    Command.RUN: RunOutput,
    Command.STATUS: StatusOutput,
    # A run of the keys asked for, so it says what it did as a run does
    Command.BACKFILL: RunOutput,
}


def output_json(*, output: Output) -> str:
    # The one text form: what the commands print and what the examples hold
    return output.model_dump_json(indent=2) + "\n"

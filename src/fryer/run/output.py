from collections import Counter
from enum import StrEnum, auto
from typing import TYPE_CHECKING, Annotated, Literal, Self

from pydantic import AfterValidator, Field, model_validator

from fryer.core.clock import UtcDatetime
from fryer.core.declaration import AssetName, Key
from fryer.core.frozen import FrozenModel
from fryer.core.ids import ContentHash, DataId, RunId
from fryer.store.interface import KeyRef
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


class LogicPart(StrEnum):
    # The data id parts every key of a table asset shares; inputs are data
    CODE = auto()
    CONFIG = auto()
    ENVIRONMENT = auto()


class Expected(StrEnum):
    # What production does with an asset once a change merges, as step 7.3
    # decides it, read from code alone
    UNCHANGED = auto()
    # Not declared at the commit compared with: built as new keys are
    ADDED = auto()
    REMOVED = auto()
    # Its logic changed and its golden did not: it aliases if every key
    # rebuilds as readers see it, and holds whole if one differs
    ALIAS_OR_HOLD = auto()
    # Its logic and its golden changed, which declares it
    PROMOTE = auto()


class Rebuilds(StrEnum):
    # How much of an asset a run rebuilds for its own change of logic, by its
    # proof level (fryer.run.proof). A key whose inputs moved is rebuilt as
    # new data whatever this says
    NOTHING = auto()
    EVERY_KEY = auto()
    # keys:N, for a change its golden does not declare: N keys drawn by the
    # new logic, the rest aliased unrebuilt once those rebuild as readers see
    DRAWN_KEYS = auto()
    # examples, for a change its golden does not declare: its unchanged
    # golden is the proof, so its keys are aliased unrebuilt
    NO_KEY = auto()


class AssetChange(FrozenModel):
    asset: AssetName
    expected: Expected
    # Empty when nothing changed, or the asset is on one side only
    changed: tuple[LogicPart, ...]
    # Each key of its example's golden file added, dropped or given another hash
    golden_keys: tuple[Key, ...]
    # The table assets it reads, directly or not, whose logic changes
    upstream: tuple[AssetName, ...]
    # Its declared proof level, as the declaration writes it, and what that
    # rebuilds for this change
    proof: str = Field(min_length=1)
    rebuilds: Rebuilds
    reason: str = Field(min_length=1)


class AgainstOutput(FrozenModel):
    # What `fryer plan --against` prints: what production would rebuild once
    # this checkout replaces the commit compared with, from code alone
    against: str = Field(min_length=1)
    commit: str = Field(min_length=1)
    head: str = Field(min_length=1)
    # The checkout holds uncommitted changes, which are compared too
    dirty: bool
    # Both commits are hashed by the code now, so where the code that works out
    # data ids changed, this may miss a change to every asset's
    hashing_changed: bool
    # By name, every table asset on either side, unchanged ones too
    assets: tuple[AssetChange, ...]

    @model_validator(mode="after")
    def _each_asset_once(self) -> Self:
        _refuse_repeats(name="assets", refs=(item.asset for item in self.assets))
        return self


class Reproduced(StrEnum):
    # What fryer verify found of a key a run recorded, rebuilt now from the
    # inputs the run recorded
    MATCHED = auto()
    DIFFERED = auto()
    # Not rebuilt: its build fails now, or its asset is no longer declared
    UNBUILT = auto()


class Matched(FrozenModel):
    asset: AssetName
    key: Key
    outcome: Literal[Reproduced.MATCHED]
    # The data id and content the run recorded; a run may build a key twice
    data_id: DataId
    recorded: ContentHash
    # The parts of the data id that differ now from the run's
    changed: tuple[LogicPart, ...]


class Differed(FrozenModel):
    asset: AssetName
    key: Key
    outcome: Literal[Reproduced.DIFFERED]
    data_id: DataId
    recorded: ContentHash
    # Where none, the same logic built other content from the same inputs
    changed: tuple[LogicPart, ...]
    rebuilt: ContentHash


class Unbuilt(FrozenModel):
    asset: AssetName
    key: Key
    outcome: Literal[Reproduced.UNBUILT]
    data_id: DataId
    recorded: ContentHash
    changed: tuple[LogicPart, ...]
    # As shown to a person
    error: str = Field(min_length=1)


# One class per outcome, so the schema says which fields go with which
VerifiedKey = Annotated[Matched | Differed | Unbuilt, Field(discriminator="outcome")]


class VerifyOutput(FrozenModel):
    # What `fryer verify <run>` prints: each version the run recorded, rebuilt
    # by the code now, in a store never published, against what it recorded
    verified_at: UtcDatetime
    # The run as recorded, with the commit and image it was built by
    run: RunRow
    # What rebuilt it: a commit or image other than the run's may build other
    # content, which changed says of the Python code, config and packages
    head: str = Field(min_length=1)
    dirty: bool
    image_digest: str | None
    # In the order the run recorded them; empty where it built nothing
    keys: tuple[VerifiedKey, ...]

    def reproduced(self) -> bool:
        return all(each.outcome == Reproduced.MATCHED for each in self.keys)


class Withdrawn(FrozenModel):
    # A key whose content a rollback took from readers
    asset: AssetName
    key: Key
    withdrawn: ContentHash
    # What readers see of it again; None where the earlier snapshot had no such key
    restored: ContentHash | None
    # Its versions are marked rejected, so no run publishes it again until its
    # data id changes; raw has none, and is taken up again as its source offers it
    rejected: bool


class RollbackOutput(FrozenModel):
    # The rollback's own run, which published the earlier snapshot as its own
    run: RunRow
    # The run whose snapshot readers see again
    to: RunId
    withdrawn: tuple[Withdrawn, ...]

    @model_validator(mode="after")
    def _each_key_once(self) -> Self:
        _refuse_repeats(name="withdrawn", refs=map(_ref, self.withdrawn))
        return self


class Removed(FrozenModel):
    # A built object neither a kept snapshot points at nor the ledger may yet
    # publish or judge again
    content_hash: ContentHash
    bytes: int = Field(ge=0)


class RetainOutput(FrozenModel):
    retained_at: UtcDatetime
    # Listed only: nothing was removed
    dry_run: bool
    # A snapshot readers stopped seeing before this is no longer kept, unless
    # current or pinned, so a query that started before it keeps its files
    replaced_before: UtcDatetime
    pinned: tuple[RunId, ...]
    # The runs whose snapshots are no longer kept, oldest first
    snapshots: tuple[RunId, ...]
    objects: tuple[Removed, ...]


def _ref(
    item: PlannedKey | Built | Held | Failed | Skipped | HeldKey | Withdrawn,
) -> str:
    return KeyRef.of(item=item).named


def _refuse_repeats(*, name: str, refs: Iterable[str]) -> None:
    repeated = [ref for ref, count in Counter(refs).items() if count > 1]
    if repeated:
        msg = f"{name} lists {', '.join(repeated)} more than once"
        raise ValueError(msg)


Output = (
    PlanOutput
    | RunOutput
    | StatusOutput
    | AgainstOutput
    | VerifyOutput
    | RollbackOutput
    | RetainOutput
)


class Command(StrEnum):
    # The commands whose JSON is a contract; each has a schema and an example
    PLAN = auto()
    RUN = auto()
    STATUS = auto()
    BACKFILL = auto()
    # fryer plan --against, which prints its own output, not a plan
    PLAN_AGAINST = auto()
    VERIFY = auto()
    ROLLBACK = auto()
    RETAIN = auto()


OUTPUTS: Mapping[Command, type[Output]] = {
    Command.PLAN: PlanOutput,
    Command.RUN: RunOutput,
    Command.STATUS: StatusOutput,
    # A run of the keys asked for, so it says what it did as a run does
    Command.BACKFILL: RunOutput,
    Command.PLAN_AGAINST: AgainstOutput,
    Command.VERIFY: VerifyOutput,
    Command.ROLLBACK: RollbackOutput,
    Command.RETAIN: RetainOutput,
}


def output_json(*, output: Output) -> str:
    # The one text form: what the commands print and what the examples hold
    return output.model_dump_json(indent=2) + "\n"

import json
from typing import TYPE_CHECKING

from fryer.core.frozen import FrozenModel
from fryer.run.retries import retry_at
from fryer.store.ledger_export import StepOutcome
from fryer.validate.registry import RAW_VALIDATORS

if TYPE_CHECKING:
    from fryer.core.ids import ContentHash
    from fryer.run.output import Held, HeldKey
    from fryer.run.retries import Retries, Streak
    from fryer.validate.validator import Check


def hold_alert(*, held: Held, kept: ContentHash | None) -> str:
    """Say what a person needs to know of one hold, for the run's summary.

    kept is what readers see under the key now, None if nothing is published.
    """
    count = len(held.failed_checks)
    checks = "a check" if count == 1 else f"{count} checks"
    kept_text = (
        "Nothing was published under it before, so readers have nothing for it yet."
        if kept is None
        else f"Readers keep {kept}, the version published before it."
    )
    return "\n".join(
        [
            (
                f"{held.asset} {held.key} is held: its new content,"
                f" {held.content_hash}, failed {checks}, so it is kept unpublished."
            ),
            *(f"  {_judged(check=check)}" for check in held.failed_checks),
            kept_text,
            "What reads it was not built this run.",
            *(
                line
                for check in held.failed_checks
                for line in _release(held=held, check=check)
            ),
        ]
    )


class Release(FrozenModel):
    # What releases one failed check, as a person reads it, and the waiver
    # entry that does, one TOML line each; none where no waiver releases it
    says: str
    entry: tuple[str, ...]


def release(*, held: Held | HeldKey, check: Check) -> Release:
    # The exact waiver entry, as fryer.validate.waiver loads it, so a person
    # who finds the data real only writes why; its reason is left empty, which
    # the file refuses, so no entry is committed without one
    judged = check_name(check=check)
    if check.validator in RAW_VALIDATORS:
        return Release(
            says=f"No waiver releases {judged}: it quarantines a download.", entry=()
        )
    if check.measured is None:
        return Release(
            says=(
                f"No waiver releases {judged}: it measured nothing, so fix the config."
            ),
            entry=(),
        )
    named = [
        ("asset", held.asset),
        ("key", held.key),
        ("content_hash", held.content_hash),
        ("validator", check.validator),
        # TOML cannot write None, so a check of the whole table leaves it out
        *([] if check.column_name is None else [("column_name", check.column_name)]),
        ("measured", check.measured),
        ("reason", ""),
    ]
    return Release(
        says=f"To release {judged}, commit to waivers.toml, with its reason:",
        entry=(
            "[[waivers]]",
            # A JSON string is a TOML basic string, escapes and all
            *(
                f"{name} = {json.dumps(value, ensure_ascii=False)}"
                for name, value in named
            ),
        ),
    )


def _release(*, held: Held, check: Check) -> list[str]:
    given = release(held=held, check=check)
    return [given.says, *(f"  {line}" for line in given.entry)]


def _judged(*, check: Check) -> str:
    measured = "nothing" if check.measured is None else check.measured
    return f"{check_name(check=check)}: measured {measured}, expected {check.expected}"


def check_name(*, check: Check) -> str:
    return (
        check.validator
        if check.column_name is None
        else f"{check.validator} of {check.column_name}"
    )


def failure_alert(*, streak: Streak, retries: Retries) -> str:
    """Say what a person needs to know of a key that keeps failing, for the summary."""
    last = streak.last
    how = (
        f"was held at its {last.action} step."
        if last.outcome == StepOutcome.HELD
        else f"failed at its {last.action} step: {last.error}"
    )
    again = retry_at(streak=streak, retries=retries).isoformat()
    return "\n".join(
        [
            (
                f"{streak.asset} {streak.key} has not got through"
                f" {streak.attempts} attempts in a row."
            ),
            f"The last, in run {last.run}, {how}",
            f"It is tried again in the first run from {again}.",
            "What reads it is not built until it gets through.",
        ]
    )

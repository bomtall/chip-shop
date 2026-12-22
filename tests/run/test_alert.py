from typing import TYPE_CHECKING

from fryer.core.ids import ContentHash
from fryer.run.alert import failure_alert, hold_alert
from fryer.run.output import Held
from fryer.run.retries import RETRIES, Streak
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import StepAction, StepOutcome
from fryer.validate.validator import Check, ValidatorName
from fryer.validate.waiver import load_waivers
from tests.run.test_attempts import ERROR, THIRD, step_row

if TYPE_CHECKING:
    from pathlib import Path

NEW = ContentHash("a" * 64)
KEPT = ContentHash("b" * 64)
NEGATIVE = Check(
    validator=ValidatorName.VALUE_RANGE,
    column_name="price",
    passed=False,
    measured="-5.0 to 275000.0",
    expected="from 0 to inf",
)
MISSING = Check(
    validator=ValidatorName.ROW_COUNT_BOUNDS,
    column_name=None,
    passed=False,
    measured=None,
    expected="from 1 to 100 rows",
)


def _held(*, checks: tuple[Check, ...]) -> Held:
    return Held(
        asset="example.sales",
        key="2024",
        outcome=StepOutcome.HELD,
        content_hash=NEW,
        failed_checks=checks,
    )


def test_an_alert_says_which_key_which_check_and_what_readers_keep() -> None:
    alert = hold_alert(held=_held(checks=(NEGATIVE,)), kept=KEPT)

    assert alert == "\n".join(
        [
            (
                f"example.sales 2024 is held: its new content, {NEW}, failed a"
                " check, so it is kept unpublished."
            ),
            "  value_range of price: measured -5.0 to 275000.0, expected from 0 to inf",
            f"Readers keep {KEPT}, the version published before it.",
            "What reads it was not built this run.",
            "To release value_range of price, commit to waivers.toml, with its reason:",
            "  [[waivers]]",
            '  asset = "example.sales"',
            '  key = "2024"',
            f'  content_hash = "{NEW}"',
            '  validator = "value_range"',
            '  column_name = "price"',
            '  measured = "-5.0 to 275000.0"',
            '  reason = ""',
        ]
    )


def test_the_waiver_entry_an_alert_gives_releases_what_it_held(
    tmp_path: Path,
) -> None:
    quoted = NEGATIVE.model_copy(
        update={"column_name": None, "measured": 'a "quoted" \\ value'}
    )
    alert = hold_alert(held=_held(checks=(quoted,)), kept=None)
    lines = alert.splitlines()
    # The entry as given, but its empty reason, which a person writes
    entry = lines[lines.index("  [[waivers]]") : -1]
    path = tmp_path / "waivers.toml"
    filled = [*entry, '  reason = "a real sale, checked"']
    path.write_text("\n".join(filled), encoding="utf-8")

    (waiver,) = load_waivers(path=path)

    assert waiver.excuses(
        ref=KeyRef(asset="example.sales", key="2024"), content_hash=NEW, check=quoted
    )


def test_an_alert_says_which_checks_no_waiver_releases() -> None:
    empty = Check(
        validator=ValidatorName.RAW_NOT_EMPTY,
        column_name=None,
        passed=False,
        measured="0 bytes",
        expected="at least 1 byte",
    )

    alert = hold_alert(held=_held(checks=(MISSING, empty)), kept=None)

    assert alert.endswith(
        "No waiver releases row_count_bounds: it measured nothing,"
        " so fix the config.\n"
        "No waiver releases raw_not_empty: it quarantines a download."
    )


def test_an_alert_lists_every_failed_check_and_says_when_nothing_is_kept() -> None:
    alert = hold_alert(held=_held(checks=(NEGATIVE, MISSING)), kept=None)

    assert "failed 2 checks" in alert
    assert "  row_count_bounds: measured nothing, expected from 1 to 100 rows" in alert
    assert "Nothing was published under it before" in alert


def _streak(*, action: StepAction, outcome: StepOutcome) -> Streak:
    last = step_row(
        run=THIRD, action=action, asset="example.sales", key="2024", outcome=outcome
    )
    return Streak(asset="example.sales", key="2024", attempts=3, last=last)


def test_a_failure_alert_says_how_often_why_and_when_it_is_tried_again() -> None:
    streak = _streak(action=StepAction.FETCH, outcome=StepOutcome.FAILED)

    alert = failure_alert(streak=streak, retries=RETRIES)

    assert alert == "\n".join(
        [
            "example.sales 2024 has not got through 3 attempts in a row.",
            f"The last, in run {THIRD}, failed at its fetch step: {ERROR}",
            "It is tried again in the first run from 2026-11-03T06:00:00+00:00.",
            "What reads it is not built until it gets through.",
        ]
    )


def test_a_failure_alert_says_when_the_last_attempt_was_held() -> None:
    streak = _streak(action=StepAction.VALIDATE, outcome=StepOutcome.HELD)

    alert = failure_alert(streak=streak, retries=RETRIES)

    assert f"The last, in run {THIRD}, was held at its validate step.\n" in alert

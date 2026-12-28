from typing import TYPE_CHECKING

from fryer.run.alert import hold_alert, release
from fryer.run.output import Held, HeldKey
from fryer.store.exported import NOTHING, exported
from fryer.store.ledger_export import StepOutcome
from fryer.ui.validation import FailingCheck, HeldView, held_views
from fryer.validate.validator import Check
from tests.run.sample_output import SALES_2025_REBUILT, THIRD, held_check
from tests.store.sample_export import SALES
from tests.ui.held import WAIVED, held_space
from tests.ui.space import sample_space

if TYPE_CHECKING:
    from pathlib import Path

HELD_KEY = HeldKey(
    asset=SALES,
    key="2025",
    content_hash=SALES_2025_REBUILT,
    failed_checks=(held_check(),),
    run=THIRD,
)
VIEW = HeldView(
    held=HELD_KEY,
    failing=(
        FailingCheck(
            check=held_check(), release=release(held=HELD_KEY, check=held_check())
        ),
    ),
    waived=(
        Check(
            validator=WAIVED.validator,
            column_name=WAIVED.column_name,
            passed=False,
            measured=WAIVED.measured,
            expected=WAIVED.expected,
        ),
    ),
)


def test_a_held_key_shows_what_holds_it_and_what_a_waiver_excused(
    tmp_path: Path,
) -> None:
    views = held_views(exported=exported(root=held_space(folder=tmp_path)))

    assert views == (VIEW,)


def test_a_held_key_is_released_by_the_entry_its_alert_gives() -> None:
    held = Held(
        asset=HELD_KEY.asset,
        key=HELD_KEY.key,
        outcome=StepOutcome.HELD,
        content_hash=HELD_KEY.content_hash,
        failed_checks=HELD_KEY.failed_checks,
    )
    given = VIEW.failing[0].release

    alert = hold_alert(held=held, kept=None).splitlines()

    assert given.says in alert
    assert [f"  {line}" for line in given.entry] == alert[-len(given.entry) :]


def test_a_hold_a_waiver_released_is_shown_no_more(tmp_path: Path) -> None:
    # The sample's second run published what a waiver released
    assert held_views(exported=exported(root=sample_space(folder=tmp_path))) == ()


def test_a_space_never_run_in_holds_nothing() -> None:
    assert held_views(exported=NOTHING) == ()

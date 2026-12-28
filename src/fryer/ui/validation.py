from typing import TYPE_CHECKING

from fryer.core.frozen import FrozenModel
from fryer.run.alert import Release, release
from fryer.run.output import HeldKey
from fryer.run.status import held_keys, waived_checks
from fryer.validate.validator import Check

if TYPE_CHECKING:
    from fryer.store.exported import Exported


class FailingCheck(FrozenModel):
    check: Check
    # As the hold's alert gave it, so the page and the alert never disagree
    release: Release


class HeldView(FrozenModel):
    held: HeldKey
    failing: tuple[FailingCheck, ...]
    # Failed too, in the run that held it, but a waiver excused each
    waived: tuple[Check, ...]


def held_views(*, exported: Exported) -> tuple[HeldView, ...]:
    # The holds that stand, as fryer status lists them
    return tuple(
        HeldView(
            held=held,
            failing=tuple(
                FailingCheck(check=check, release=release(held=held, check=check))
                for check in held.failed_checks
            ),
            waived=waived_checks(exported=exported, held=held),
        )
        for held in held_keys(exported=exported)
    )

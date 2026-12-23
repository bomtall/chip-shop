from typing import TYPE_CHECKING

from pydantic import Field

from fryer.core.frozen import FrozenModel
from fryer.core.ids import ContentHash
from fryer.run.output import Built, Held
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import CheckRow, StepOutcome, WaiverRow
from fryer.validate.rejudge import waive
from fryer.validate.validator import Check
from fryer.validate.waiver import Waiver

if TYPE_CHECKING:
    from fryer.core.ids import RunId


class Judgement(FrozenModel):
    # What judging one key's new content found, raw or built alike, so a held
    # download and a held build are recorded and reported one way
    ref: KeyRef
    content_hash: ContentHash
    checks: tuple[Check, ...] = Field(min_length=1)
    # The committed waivers that excuse a failed check; none for a download,
    # which no waiver releases
    waived: tuple[Waiver, ...]

    def failed(self) -> tuple[Check, ...]:
        # What holds the key: failed, and excused by no waiver
        return waive(
            ref=self.ref,
            content_hash=self.content_hash,
            checks=self.checks,
            waivers=self.waived,
        ).failing()

    def outcome(self) -> StepOutcome:
        return StepOutcome.HELD if self.failed() else StepOutcome.SUCCEEDED

    def result(self) -> Built | Held:
        # A held key is retried by the planner, and readers keep what they see
        failed = self.failed()
        if failed:
            return Held(
                asset=self.ref.asset,
                key=self.ref.key,
                outcome=StepOutcome.HELD,
                content_hash=self.content_hash,
                failed_checks=failed,
            )
        return Built(
            asset=self.ref.asset,
            key=self.ref.key,
            outcome=StepOutcome.SUCCEEDED,
            content_hash=self.content_hash,
        )

    def check_rows(self, *, run: RunId) -> tuple[CheckRow, ...]:
        # For the ledger's checks, by the content judged
        return tuple(
            CheckRow(
                run=run,
                asset=self.ref.asset,
                key=self.ref.key,
                content_hash=self.content_hash,
                **check.model_dump(),
            )
            for check in self.checks
        )

    def waiver_rows(self, *, run: RunId) -> tuple[WaiverRow, ...]:
        # For the ledger's waivers, as this run applied them
        return tuple(waiver.row(run=run) for waiver in self.waived)

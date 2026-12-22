from functools import partial
from typing import TYPE_CHECKING

from pydantic import Field

from fryer.core.declaration import RAW_PREFIX
from fryer.core.frozen import FrozenModel
from fryer.core.ids import ContentHash
from fryer.run.output import Built, Held
from fryer.store.fetch_record import stored_size
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import CheckRow, FetchRow, StepOutcome
from fryer.validate.raw import RawSubject
from fryer.validate.raw_attached import raw_validators
from fryer.validate.validator import Check

if TYPE_CHECKING:
    from fryer.core.declaration import Declaration
    from fryer.core.ids import RunId
    from fryer.store.interface import Store


class QuarantineError(Exception):
    pass


class RawJudgement(FrozenModel):
    # What judging one download found. Its bytes are kept in the raw store
    # whatever it found, as nothing can fetch them again; only a download that
    # passed every check may be published or built from
    ref: KeyRef
    content_hash: ContentHash
    checks: tuple[Check, ...] = Field(min_length=1)

    def failed(self) -> tuple[Check, ...]:
        return tuple(check for check in self.checks if not check.passed)

    def cleared_content(self) -> ContentHash:
        # The one way to the content a run may publish under the key, and build
        # from, so a quarantined download cannot reach either
        failed = self.failed()
        if failed:
            names = ", ".join(check.validator for check in failed)
            msg = (
                f"{self.ref.asset} {self.ref.key} is quarantined: its bytes are kept"
                f" as {self.content_hash}, but they failed {names}, so they are"
                " neither published nor built from"
            )
            raise QuarantineError(msg)
        return self.content_hash

    def result(self) -> Built | Held:
        # A quarantined download is held as a built key is, so the planner
        # retries the key and readers keep what they see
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
        # For the ledger's checks, by the raw content, as a built key's are by its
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


def judge_download(
    *,
    declaration: Declaration,
    store: Store,
    fetch: FetchRow,
    published: ContentHash | None,
) -> RawJudgement:
    """Judge a stored download by its source's raw validators.

    published is what readers see now under the key, None until one is.
    """
    asset = f"{RAW_PREFIX}{declaration.name}"
    if fetch.asset != asset:
        msg = f"a fetch of {fetch.asset} is not judged as {asset}"
        raise QuarantineError(msg)
    # Judged as stored, since what is stored is what would be built from
    subject = RawSubject(
        read=partial(store.open_raw, content=fetch.content_hash),
        size=fetch.bytes,
        previous_size=(
            None if published is None else stored_size(store=store, content=published)
        ),
    )
    return RawJudgement(
        ref=KeyRef(asset=fetch.asset, key=fetch.key),
        content_hash=fetch.content_hash,
        checks=tuple(
            validator.check(subject=subject)
            for validator in raw_validators(declaration=declaration)
        ),
    )

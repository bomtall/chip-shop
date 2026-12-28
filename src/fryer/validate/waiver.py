import tomllib
from typing import TYPE_CHECKING, Self

from pydantic import Field, ValidationError, model_validator

from fryer.core.declaration import AssetName, Identifier, Key
from fryer.core.frozen import FrozenModel
from fryer.core.ids import ContentHash, Digest
from fryer.core.load import describe_error
from fryer.core.problems import listed
from fryer.store.ledger_export import WaiverRow
from fryer.validate.registry import RAW_VALIDATORS
from fryer.validate.validator import ValidatorName

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.ids import RunId
    from fryer.store.interface import KeyRef
    from fryer.validate.validator import Check


class WaiverError(Exception):
    pass


class Waiver(FrozenModel):
    # Releases one held key whose anomaly is genuine. It names the content it
    # excuses and what was measured, so it cannot excuse a later anomaly, of a
    # rebuilt key or of another check
    asset: AssetName
    key: Key
    content_hash: Digest
    validator: ValidatorName
    # TOML cannot write None, so a check of the whole table leaves it out
    column_name: Identifier | None = None
    # As the check measured it; a check that measured nothing, such as of a
    # missing column, is a config fix, never a genuine anomaly
    measured: str
    reason: str = Field(min_length=1)

    @model_validator(mode="after")
    def _of_a_built_key(self) -> Self:
        # A raw check quarantines a download, which is not a held key
        if self.validator in RAW_VALIDATORS:
            msg = f"{self.validator} judges a raw download, which no waiver releases"
            raise ValueError(msg)
        return self

    def excuses(self, *, ref: KeyRef, content_hash: ContentHash, check: Check) -> bool:
        return (
            not check.passed
            and (self.asset, self.key) == (ref.asset, ref.key)
            and self.content_hash == content_hash
            and (self.validator, self.column_name, self.measured)
            == (check.validator, check.column_name, check.measured)
        )

    def row(self, *, run: RunId) -> WaiverRow:
        # What the ledger records when a run applies it
        return WaiverRow(
            run=run,
            asset=self.asset,
            key=self.key,
            content_hash=ContentHash(self.content_hash),
            validator=self.validator,
            column_name=self.column_name,
            measured=self.measured,
            reason=self.reason,
        )


class _Waivers(FrozenModel):
    # An empty file releases nothing
    waivers: tuple[Waiver, ...] = ()

    @model_validator(mode="after")
    def _each_check_once(self) -> Self:
        # One check has one measurement, so a second waiver of it is stale
        seen: set[tuple[object, ...]] = set()
        for waiver in self.waivers:
            excused = (
                waiver.asset,
                waiver.key,
                waiver.content_hash,
                waiver.validator,
                waiver.column_name,
            )
            if excused in seen:
                on = "the table" if waiver.column_name is None else waiver.column_name
                msg = (
                    f"{waiver.asset} {waiver.key} has two waivers of"
                    f" {waiver.validator} on {on}"
                )
                raise ValueError(msg)
            seen.add(excused)
        return self


def load_waivers(*, path: Path) -> tuple[Waiver, ...]:
    # The committed waivers, outside every declaration and so outside the
    # config hash: a waiver releases a key, it does not change what is built
    try:
        data = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as error:
        msg = f"{path}: not readable as TOML: {error}"
        raise WaiverError(msg) from error
    try:
        return _Waivers.model_validate(data).waivers
    except ValidationError as error:
        problems = [describe_error(error=each) for each in error.errors()]
        raise WaiverError(listed(heading=str(path), problems=problems)) from error

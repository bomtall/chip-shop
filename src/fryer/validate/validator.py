from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import StrEnum, auto
from typing import TYPE_CHECKING, ClassVar

from fryer.core.frozen import FrozenModel

if TYPE_CHECKING:
    import polars as pl

    from fryer.core.declaration import AssetName, Key
    from fryer.validate.profile import Profile


class ValidatorName(StrEnum):
    # Never removed once used: past checks and waivers in the ledger name it
    ROW_COUNT_BOUNDS = auto()


class Check(FrozenModel):
    # What every validator returns
    validator: ValidatorName
    # None for a check of the whole table, such as its row count
    column_name: str | None
    passed: bool
    # Text, as the ledger keeps it; a waiver names it, so it must not vary
    measured: str | None
    # The rule as a person reads it, for alerts and the console
    expected: str


@dataclass(frozen=True, kw_only=True)
class Subject:
    # What a validator judges: one built key, unpublished until it passes
    asset: AssetName
    key: Key
    # Scanned only by validators that need the rows; most read the profile alone
    data: pl.LazyFrame
    profile: Profile
    # The key's previous version and its neighbours, for drift; empty at first
    baseline: tuple[Profile, ...]


def measured_text(*, value: float) -> str:
    # repr gives the shortest text that reads back as the same number
    return repr(value)


class Validator(FrozenModel, ABC):
    # Each validator is a class whose fields are its parameters, so a dataset's
    # config is checked against them when it loads, not when the validator runs
    name: ClassVar[ValidatorName]

    @abstractmethod
    def check(self, *, subject: Subject) -> Check: ...

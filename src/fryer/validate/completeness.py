from abc import abstractmethod
from typing import TYPE_CHECKING, Self, override

from pydantic import Field, model_validator

from fryer.core.declaration import Identifier
from fryer.core.ordered import refuse_unordered
from fryer.validate.drift import Change, MaxChange, change_text, within_change
from fryer.validate.validator import (
    Check,
    Subject,
    Validator,
    ValidatorName,
    measured_text,
)

if TYPE_CHECKING:
    from fryer.validate.profile import Profile


class RowCountBounds(Validator):
    name = ValidatorName.ROW_COUNT_BOUNDS

    low: int = Field(ge=0)
    high: int

    @model_validator(mode="after")
    def _ordered(self) -> Self:
        refuse_unordered(low=self.low, high=self.high)
        return self

    @override
    def check(self, *, subject: Subject) -> Check:
        measured = subject.profile.row_count
        return Check(
            validator=self.name,
            column_name=None,
            passed=self.low <= measured <= self.high,
            measured=measured_text(value=measured),
            expected=f"between {self.low} and {self.high} rows",
        )


class NullRate(Validator):
    # A share, not a count, so one threshold holds for keys of any size
    name = ValidatorName.NULL_RATE

    column: Identifier
    maximum: float = Field(ge=0, le=1)

    @override
    def check(self, *, subject: Subject) -> Check:
        # The profile counts nulls already, so a waiver re-judges with no scan
        rate = _null_rate(profile=subject.profile, column=self.column)
        return Check(
            validator=self.name,
            column_name=self.column,
            # None when the column is missing, which ColumnsMatch names
            passed=rate is not None and rate <= self.maximum,
            measured=None if rate is None else measured_text(value=rate),
            expected=f"at most {measured_text(value=self.maximum)} of rows null",
        )


def _share(*, part: int, whole: int) -> float:
    # A key with no rows has no nulls; RowCountBounds judges its emptiness
    return part / whole if whole else 0.0


def _null_rate(*, profile: Profile, column: str) -> float | None:
    # None when the column is missing
    profiled = profile.columns.get(column)
    if profiled is None:
        return None
    return _share(part=profiled.null_count, whole=profile.row_count)


class _ChangeFromPrevious(Validator):
    """Judge a key's value against its previous version's, from both profiles.

    A key not yet published, or whose previous version has no such value,
    passes, as drift does before its baseline exists.
    """

    max_change: MaxChange
    change: Change

    @abstractmethod
    def _value(self, *, profile: Profile) -> float | None:
        """Read the value, or None when the profile has no such column."""

    @abstractmethod
    def _column_name(self) -> str | None: ...

    def _previous_value(self, *, profile: Profile) -> float | None:
        return self._value(profile=profile)

    def _label(self) -> str:
        return self.name.removesuffix("_change").replace("_", " ")

    @override
    def check(self, *, subject: Subject) -> Check:
        value = self._value(profile=subject.profile)
        previous = subject.baseline.previous
        before = None if previous is None else self._previous_value(profile=previous)
        if value is None:
            # A missing column, which ColumnsMatch names
            passed = False
        else:
            passed = before is None or within_change(
                value=value,
                centre=before,
                change=self.change,
                max_change=self.max_change,
            )
        if before is None:
            expected = f"{self._label()} judged once a previous version holds it"
        else:
            changed = change_text(
                centre=before, change=self.change, max_change=self.max_change
            )
            expected = f"{self._label()} {changed}, the previous version's"
        return Check(
            validator=self.name,
            column_name=self._column_name(),
            passed=passed,
            measured=None if value is None else measured_text(value=value),
            expected=expected,
        )


class RowCountChange(_ChangeFromPrevious):
    # A share suits most keys; an amount suits a key whose previous version
    # was empty, which a share would allow no change from
    name = ValidatorName.ROW_COUNT_CHANGE

    @override
    def _value(self, *, profile: Profile) -> float:
        return profile.row_count

    @override
    def _column_name(self) -> None:
        return None


class NullRateChange(_ChangeFromPrevious):
    # An amount suits a column that was rarely null, which a share would
    # allow almost no change from
    name = ValidatorName.NULL_RATE_CHANGE

    column: Identifier

    @override
    def _value(self, *, profile: Profile) -> float | None:
        return _null_rate(profile=profile, column=self.column)

    @override
    def _previous_value(self, *, profile: Profile) -> float | None:
        # An empty previous version held no values to give a rate, so its 0
        # would be made up
        if profile.row_count == 0:
            return None
        return self._value(profile=profile)

    @override
    def _column_name(self) -> str:
        return self.column

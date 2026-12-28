import string
from enum import StrEnum, auto
from typing import TYPE_CHECKING, override

import polars as pl

from fryer.core.declaration import Identifier
from fryer.validate.profile import TextProfile
from fryer.validate.validator import (
    Check,
    Subject,
    Validator,
    ValidatorName,
    measured_text,
)

if TYPE_CHECKING:
    from collections.abc import Mapping


class Format(StrEnum):
    POSTCODE = auto()
    LSOA_CODE = auto()
    LSOA_OR_DATA_ZONE = auto()
    GSS_CODE = auto()


# The shapes a value may take, read character by character, since regular
# expressions are not used here: an A stands for any capital letter, a 9 for
# any digit, and any other character for itself
_SHAPES: Mapping[Format, tuple[str, ...]] = {
    # The outward code, a space, then the inward code, as the source writes it
    Format.POSTCODE: (
        "A9 9AA",
        "A99 9AA",
        "AA9 9AA",
        "AA99 9AA",
        "A9A 9AA",
        "AA9A 9AA",
        # Newport's non-geographic postcodes, whose outward code is the
        # letters NPT, which the directory still lists
        "NPT 9AA",
    ),
    # England's and Wales's, as the GSS codes them
    Format.LSOA_CODE: ("E01999999", "W01999999"),
    # Those, and Scotland's data zones, which the ONS Postcode Directory gives
    # as the LSOA of a postcode there, among them a few on the border that
    # Land Registry sells in England
    Format.LSOA_OR_DATA_ZONE: ("E01999999", "W01999999", "S01999999"),
    # A letter for the country, then the entity and the area, as the GSS codes
    # every area; S99999999 and the like are its pseudo codes, for a postcode
    # in no area of the kind
    Format.GSS_CODE: ("A99999999",),
}
# Values that fit as they are, since a shape cannot spell a letter A
_EXACT: Mapping[Format, tuple[str, ...]] = {
    # Girobank's postcode, the one outward code of three letters but NPT
    Format.POSTCODE: ("GIR 0AA",),
}
_CLASSES: Mapping[str, tuple[str, ...]] = {
    "A": tuple(string.ascii_uppercase),
    "9": tuple(string.digits),
}


def _fits(*, value: pl.Expr, shape: str) -> pl.Expr:
    return (value.str.len_chars() == len(shape)) & pl.all_horizontal(
        value.str.slice(offset, 1).is_in(_CLASSES.get(character, (character,)))
        for offset, character in enumerate(shape)
    )


class TextFormat(Validator):
    name = ValidatorName.TEXT_FORMAT

    column: Identifier
    format: Format

    @override
    def check(self, *, subject: Subject) -> Check:
        profiled = subject.profile.columns.get(self.column)
        unfit = (
            self._unfit(data=subject.data)
            if isinstance(profiled, TextProfile)
            else None
        )
        return Check(
            validator=self.name,
            column_name=self.column,
            # None when the column is missing or not text, which ColumnType names
            passed=unfit == 0,
            measured=None if unfit is None else measured_text(value=unfit),
            expected=f"only values in the {self.format} format",
        )

    def _unfit(self, *, data: pl.LazyFrame) -> int:
        # The rows whose value fits no shape. A null fits as null, which the
        # sum skips, since a null is NotNull's to judge
        value = pl.col(self.column).cast(pl.String)
        fits = pl.any_horizontal(
            value.is_in(_EXACT.get(self.format, ())),
            *(_fits(value=value, shape=shape) for shape in _SHAPES[self.format]),
        )
        return data.select(fits.not_().sum()).collect(engine="streaming").item()

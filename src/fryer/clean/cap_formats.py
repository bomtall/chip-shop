import operator
from dataclasses import dataclass
from enum import StrEnum, auto
from functools import cache
from typing import TYPE_CHECKING

from fryer.clean.sheet_cells import number_text
from fryer.core.capped_figures import CAP_MARK

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

# How a number format, an XLSX file's or an XLS file's, parts its sections,
# each showing the numbers its condition holds for, or, where none gives one,
# those of a sign, as [<104]0.0;[>=104]"104+" shows a number under 104 to one
# decimal place and one from 104 as the text 104+; a text shown as written
# stands between double quotes, a character after a backslash is shown as it
# is, and a condition, a colour or a locale stands between square brackets
# before the rest of its section
SECTIONS_PARTED_BY = ";"
QUOTE = '"'
ESCAPE = "\\"
OPENS, CLOSES = "[", "]"


class Comparison(StrEnum):
    # How a condition compares a number with its own
    AT_MOST = auto()
    AT_LEAST = auto()
    OTHER_THAN = auto()
    UNDER = auto()
    OVER = auto()
    EQUAL = auto()


# Each as a format writes it, those of two characters first, so <= is not
# read as <, then a number starting with =, and what it asks of two numbers
WRITTEN: Mapping[str, Comparison] = {
    "<=": Comparison.AT_MOST,
    ">=": Comparison.AT_LEAST,
    "<>": Comparison.OTHER_THAN,
    "<": Comparison.UNDER,
    ">": Comparison.OVER,
    "=": Comparison.EQUAL,
}
COMPARED: Mapping[Comparison, Callable[[float, float], bool]] = {
    Comparison.AT_MOST: operator.le,
    Comparison.AT_LEAST: operator.ge,
    Comparison.OTHER_THAN: operator.ne,
    Comparison.UNDER: operator.lt,
    Comparison.OVER: operator.gt,
    Comparison.EQUAL: operator.eq,
}
# A format that may show a cap holds the mark then a quote, so any other is
# passed over unparsed, as nearly every one is
CAP_ENDS = f"{CAP_MARK}{QUOTE}"


@dataclass(frozen=True, kw_only=True)
class Condition:
    # The numbers a section shows: those that compare so with its number
    comparison: Comparison
    bound: float

    def holds(self, *, value: float) -> bool:
        return COMPARED[self.comparison](value, self.bound)


@dataclass(frozen=True, kw_only=True)
class Section:
    # A section of a format: its condition, or None where it gives none, and
    # the cap it shows in place of a number, as 104+, or None where it shows
    # the number
    condition: Condition | None
    cap: str | None

    def shows(self, *, value: float) -> bool:
        return self.condition is None or self.condition.holds(value=value)


@dataclass(frozen=True, kw_only=True)
class Miscapped:
    # A number under a format that shows a cap, read neither as the number nor
    # as the cap, as a refusal says what its cell holds
    holds: str


class _FormatError(Exception):
    # A format that shows a cap but whose sections do not read
    pass


def shows_cap(*, code: str) -> bool:
    """Whether a number format has a section that shows a cap in place of a number.

    A section whose text, past any condition, colour or locale, is a text in
    double quotes alone, of a whole number then the cap's mark, as "104+",
    which the owners decided on 2027-01-02 is read as the number it caps,
    the cap kept. Any other format shows a number, or text beside it, a sign
    among it, as +0.0, or an exponent's, as 0.00E+00, and is read as the
    number, as before.
    """
    return CAP_ENDS in code and any(
        parts is not None and _cap(text=parts[1]) is not None
        for parts in (_groups(text=section) for section in _sections(code=code))
    )


def shown_cap(*, code: str, value: float) -> str | Miscapped | None:
    """Give the cap a number format that shows one shows for a number, as 104+.

    The section shown is the first whose condition holds for the number, or
    that gives none, as Excel shows the rest under it; None where that
    section shows the number, or none does. A number shown as a cap is read
    as the cap where it is the cap's own number, as 104 under 104+. One shown
    as a cap it is not, as 110 under 104+, whose figure the file and its
    format give otherwise; one under a format of no condition, whose sections
    go by a number's sign, as no real one found does; and one under a format
    whose sections do not read, as a condition of no number, are Miscapped,
    for the build to fail. Asked only of a format that shows_cap says shows a
    cap.
    """
    under = f"the number {number_text(value=value)} under the format {code}"
    try:
        sections = _read(code=code)
    except _FormatError as error:
        return Miscapped(holds=f"{under}, {error}")
    shown = next((each for each in sections if each.shows(value=value)), None)
    if shown is None or shown.cap is None:
        return None
    if float(shown.cap.removesuffix(CAP_MARK)) != value:
        return Miscapped(
            holds=f"{under}, which shows it as {shown.cap}, a cap that is not its"
            " own, so it is read as neither"
        )
    return shown.cap


@cache
def _read(*, code: str) -> tuple[Section, ...]:
    # Once a format, as every cell under it reads it alike
    sections = tuple(_section(text=text) for text in _sections(code=code))
    if all(each.condition is None for each in sections):
        msg = (
            "which shows a cap by a number's sign alone, not by a condition, so is"
            " not read as one"
        )
        raise _FormatError(msg)
    return sections


def _sections(*, code: str) -> list[str]:
    # Parted at each semicolon outside a quoted text and not escaped
    sections, current = [], ""
    quoted = escaped = False
    for character in code:
        if escaped:
            escaped = False
        elif character == ESCAPE:
            escaped = True
        elif character == QUOTE:
            quoted = not quoted
        elif character == SECTIONS_PARTED_BY and not quoted:
            sections.append(current)
            current = ""
            continue
        current += character
    return [*sections, current]


def _section(*, text: str) -> Section:
    parts = _groups(text=text)
    if parts is None:
        msg = f"whose section {text} opens a {OPENS} it does not close, so is not read"
        raise _FormatError(msg)
    groups, rest = parts
    conditions = [group for group in groups if group.startswith(tuple(WRITTEN))]
    if len(conditions) > 1:
        msg = f"whose section {text} gives two conditions, so is not read"
        raise _FormatError(msg)
    condition = _condition(written=conditions[0]) if conditions else None
    return Section(condition=condition, cap=_cap(text=rest))


def _condition(*, written: str) -> Condition:
    comparison = next(each for each in WRITTEN if written.startswith(each))
    try:
        bound = float(written.removeprefix(comparison))
    except ValueError as error:
        msg = f"whose condition [{written}] compares with no number, so is not read"
        raise _FormatError(msg) from error
    return Condition(comparison=WRITTEN[comparison], bound=bound)


def _groups(*, text: str) -> tuple[tuple[str, ...], str] | None:
    # What stands in square brackets before the rest of a section, each less
    # its brackets, and the rest; None where a bracket is not closed
    groups: list[str] = []
    rest = text
    while rest.startswith(OPENS):
        group, closes, rest = rest.removeprefix(OPENS).partition(CLOSES)
        if not closes:
            return None
        groups.append(group)
    return tuple(groups), rest


def _cap(*, text: str) -> str | None:
    # The cap a section's text shows, as 104+ of "104+", or None
    quoted = text.removeprefix(QUOTE).removesuffix(QUOTE)
    number = quoted.removesuffix(CAP_MARK)
    shown = (
        len(text) == len(quoted) + len(QUOTE) * 2
        and quoted != number
        and number.isascii()
        and number.isdigit()
    )
    return quoted if shown else None

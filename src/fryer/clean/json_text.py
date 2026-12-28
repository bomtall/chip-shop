import json
import math
from typing import TYPE_CHECKING, Protocol

from fryer.clean.error import CleanError

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator
    from pathlib import Path

# How a page of JSON is read, and each value in it as text for clean_table to
# cast as it does a text file's fields, whichever paged pattern kept the page

# A digit a number's text holds, before its exponent, only if it is not zero
NON_ZERO = "123456789"


class ItemsOf[T](Protocol):
    def __call__(self, *, page: object, number: int) -> Iterable[T]: ...


def page_items[T](*, path: Path, items_of: ItemsOf[T]) -> Iterator[T]:
    # One page, as a paged pattern keeps each, on a line of its own. Read a
    # page at a time, so no more than one page's JSON is held at once
    with path.open("rb") as file:
        for number, line in enumerate(file, start=1):
            yield from items_of(
                page=parsed_page(line=line, number=number), number=number
            )


def parsed_page(*, line: bytes, number: int) -> object:
    try:
        return json.loads(
            line,
            parse_constant=_refuse_constant,
            parse_float=_held_float,
            object_pairs_hook=lambda pairs: _object(pairs=pairs, number=number),
        )
    except ValueError as error:
        msg = f"page {number} is not JSON: {error}"
        raise CleanError(msg) from error


def _refuse_constant(constant: str) -> object:
    # Python's reader takes NaN and Infinity, which JSON does not have
    msg = f"{constant} is not a JSON value"
    raise CleanError(msg)


def _held_float(text: str) -> float:
    # Python reads a number too big for a float as infinity and one too small
    # as zero, so either is refused, as cast refuses it in a text file, rather
    # than read as a value the source did not write
    value = float(text)
    if math.isinf(value):
        msg = f"{text} is too big for a float"
        raise CleanError(msg)
    mantissa = text.lower().partition("e")[0]
    if value == 0 and any(digit in mantissa for digit in NON_ZERO):
        msg = f"{text} is too small for a float"
        raise CleanError(msg)
    return value


def _object(*, pairs: list[tuple[str, object]], number: int) -> dict[str, object]:
    # Python's reader keeps the last of a member named twice, so the other
    # value would be lost without notice
    found: dict[str, object] = {}
    for name, value in pairs:
        if name in found:
            msg = f"page {number} holds {name} twice"
            raise CleanError(msg)
        found[name] = value
    return found


def json_text(*, value: object) -> str | None:
    # As JSON wrote it, so casting the text gives the value the source meant:
    # a float's repr is the shortest text that reads back as that float
    match value:
        case None:
            return None
        case bool():
            return "true" if value else "false"
        case str():
            return value
        case int():
            return str(value)
        case float():
            return repr(value)
        case _:
            msg = "a property holds a list or an object, not a value"
            raise CleanError(msg)

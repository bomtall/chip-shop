import json

from fryer.clean.error import CleanError

# How a page of JSON is read, and each value in it as text for clean_table to
# cast as it does a text file's fields, whichever paged pattern kept the page


def parsed_page(*, line: bytes, number: int) -> object:
    # One page, as a paged pattern keeps each, on a line of its own
    try:
        return json.loads(line, parse_constant=_refuse_constant)
    except ValueError as error:
        msg = f"page {number} is not JSON: {error}"
        raise CleanError(msg) from error


def _refuse_constant(constant: str) -> object:
    # Python's reader takes NaN and Infinity, which JSON does not have
    msg = f"{constant} is not a JSON value"
    raise CleanError(msg)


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

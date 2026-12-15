from datetime import date
from enum import StrEnum, auto

QUARTERS = 4
MONTHS = 12


class KeyFormatError(ValueError):
    pass


class Step(StrEnum):
    YEAR = auto()
    QUARTER = auto()
    MONTH = auto()
    DAY = auto()


def period_on(*, step: Step, day: date) -> int:
    # One integer per period, so a lag is a subtraction and needs no calendar
    match step:
        case Step.YEAR:
            return day.year
        case Step.QUARTER:
            return QUARTERS * day.year + (day.month - 1) // 3
        case Step.MONTH:
            return MONTHS * day.year + day.month - 1
        case _:  # Step.DAY
            return day.toordinal()


def key_of(*, step: Step, period: int) -> str:
    # The one place each format is written; every one starts with its year, so
    # within a step the keys sort in time order
    match step:
        case Step.YEAR:
            return f"{period:04d}"
        case Step.QUARTER:
            year, quarter = divmod(period, QUARTERS)
            return f"{year:04d}-Q{quarter + 1}"
        case Step.MONTH:
            year, month = divmod(period, MONTHS)
            return f"{year:04d}-{month + 1:02d}"
        case _:  # Step.DAY
            return date.fromordinal(period).isoformat()


def first_day(*, step: Step, key: str) -> date:
    example = key_of(step=step, period=period_on(step=step, day=date(1995, 1, 31)))
    problem = f"{key!r} is not a {step} key, such as {example}"
    try:
        day = _first_day(step=step, key=key)
    except ValueError as error:
        raise KeyFormatError(problem) from error
    # A round trip refuses what int() and fromisoformat() let through, such as
    # "2024-5", "+2024", "1_995", "20240531" and digits from other scripts
    if key_of(step=step, period=period_on(step=step, day=day)) != key:
        raise KeyFormatError(problem)
    return day


def _first_day(*, step: Step, key: str) -> date:
    year, _, rest = key.partition("-")
    if not _digits(text=year, count=len("YYYY")):
        raise ValueError(key)
    match step:
        case Step.YEAR:
            if rest:
                raise ValueError(key)
            return date(int(year), 1, 1)
        case Step.QUARTER:
            quarter = rest.removeprefix("Q")
            if quarter == rest or not _digits(text=quarter, count=len("N")):
                raise ValueError(key)
            return date(int(year), 3 * (int(quarter) - 1) + 1, 1)
        case Step.MONTH:
            if not _digits(text=rest, count=len("MM")):
                raise ValueError(key)
            return date(int(year), int(rest), 1)
        case _:  # Step.DAY
            return date.fromisoformat(key)


def _digits(*, text: str, count: int) -> bool:
    # A fixed count, checked before int(), which would overflow on a long run
    return len(text) == count and text.isascii() and text.isdigit()

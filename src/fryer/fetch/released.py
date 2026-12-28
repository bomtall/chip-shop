import time
from datetime import date


def released_on(*, name: str, names: tuple[str, ...]) -> date | None:
    # The day a release's name says it is of, by the first format it fits.
    # Parsed as a struct, not a datetime, as it has no time of day, and month
    # names in English, as Python reads them unless a locale is set
    for each in names:
        try:
            parsed = time.strptime(name, each)
        except ValueError:
            continue
        return date(parsed.tm_year, parsed.tm_mon, parsed.tm_mday)
    return None

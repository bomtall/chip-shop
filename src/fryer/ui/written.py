# Numbers as a dashboard's text writes them, each worked out from the data

# A fraction is written to four significant digits, which would write one of
# tens of thousands in powers of ten, so one of thousands is written whole
WRITTEN_WHOLE = 1_000


def pounds(*, value: float) -> str:
    return f"£{value:,.0f}"


def whole(*, value: int) -> str:
    return f"{value:,}"


def percent(*, value: float) -> str:
    return f"{value:.1%}"


def figure_text(*, value: float) -> str:
    # As a declaration writes it: a whole number with its thousands marked,
    # and a fraction to four significant digits
    if value.is_integer() or abs(value) >= WRITTEN_WHOLE:
        return f"{value:,.0f}"
    return f"{value:.4g}"

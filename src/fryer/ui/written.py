# Numbers as a dashboard's text writes them, each worked out from the data


def pounds(*, value: float) -> str:
    return f"£{value:,.0f}"


def whole(*, value: int) -> str:
    return f"{value:,}"


def percent(*, value: float) -> str:
    return f"{value:.1%}"


def decimal(*, value: float) -> str:
    return f"{value:,.1f}"


def figure_text(*, value: float) -> str:
    # As a declaration writes it: a whole number with its thousands marked,
    # and a fraction to four significant digits
    if value.is_integer():
        return f"{value:,.0f}"
    return f"{value:.4g}"


def times(*, value: float) -> str:
    # A ratio, as one figure is so many times another
    return f"{value:.1f} times"

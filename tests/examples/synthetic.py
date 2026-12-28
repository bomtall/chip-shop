# ISO 3166 leaves the codes from QM to QZ to its users, so no country has one,
# and neither WHO nor the World Bank gives one to a grouping of countries
FAKE_FIRST = "Q"
FAKE_SECOND = ("M", "Z")
FAKE_NAME = "Synthetic "


def fake_code(*, code: str) -> bool:
    low, high = FAKE_SECOND
    return code[:1] == FAKE_FIRST and low <= code[1:2] <= high

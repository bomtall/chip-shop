import pytest

from fryer.clean.cap_formats import Miscapped, shown_cap, shows_cap

# The format NHS England's referral to treatment gives a median or a
# percentile wait in its XLSX files: to one decimal place under 104 weeks, and
# 104+ from it, the last band's end
CAPPED = '[<104]0.0;[>=104]"104+"'


@pytest.mark.parametrize(
    "code",
    [
        pytest.param(CAPPED, id="by a condition"),
        pytest.param('[<52]0.0;[>=52]"52+"', id="another cap"),
        pytest.param('[Blue][>=104]"104+";0.0', id="after a colour, then the rest"),
        pytest.param('[>=104]"104+";[<0]"-";0.0', id="among three"),
    ],
)
def test_a_format_with_a_quoted_number_then_the_mark_shows_a_cap(code: str) -> None:
    assert shows_cap(code=code)


@pytest.mark.parametrize(
    "code",
    [
        pytest.param("0.0", id="a number"),
        pytest.param("0.00E+00", id="an exponent's sign"),
        pytest.param("+0.0;-0.0", id="a number's sign"),
        pytest.param('"+"0.0', id="a quoted sign before a number"),
        pytest.param('[>=104]"over 104+"', id="words before the cap"),
        pytest.param('[>=104]"104+ weeks"', id="words after the mark"),
        pytest.param('[>=104]"+"', id="the mark alone"),
        pytest.param('[>=104]"10.5+"', id="no whole number"),
        pytest.param('[>=104]0"+"', id="the number shown, then the mark"),
        pytest.param('[>=104"104+"', id="a bracket not closed"),
        pytest.param('"104;+"', id="a semicolon quoted"),
    ],
)
def test_any_other_format_shows_no_cap(code: str) -> None:
    # So its numbers are read as fastexcel reads them, as before
    assert not shows_cap(code=code)


@pytest.mark.parametrize(
    ("code", "value", "shown"),
    [
        pytest.param(CAPPED, 104, "104+", id="the cap"),
        pytest.param(CAPPED, 103.75, None, id="under it"),
        pytest.param('[<52]0.0;[>=52]"52+"', 52, "52+", id="another cap"),
        pytest.param('[<104]0.0;"104+"', 104, "104+", id="the rest"),
        pytest.param('[<=103]0.0;[>103]"104+"', 104, "104+", id="after at most"),
        pytest.param('[=104]"104+";0.0', 104, "104+", id="equal"),
        pytest.param('[<>104]0.0;"104+"', 104, "104+", id="not equal"),
        pytest.param('[<104]0.0;[>200]"104+"', 104, None, id="in no section"),
        pytest.param('[Red][<104]0.0;[$-809][>=104]"104+"', 104, "104+", id="colours"),
        pytest.param('[<104]"a\\;b"0.0;[>=104]"104+"', 104, "104+", id="escaped"),
    ],
)
def test_a_number_shows_the_cap_of_the_first_section_it_meets(
    code: str, value: float, shown: str | None
) -> None:
    assert shown_cap(code=code, value=value) == shown


@pytest.mark.parametrize(
    ("code", "value", "why"),
    [
        pytest.param(
            CAPPED,
            110,
            f"the number 110 under the format {CAPPED}, which shows it as 104+, a"
            " cap that is not its own, so it is read as neither",
            id="past the cap",
        ),
        pytest.param(
            '[<100]0.0;[>=100]"104+"',
            102.5,
            'the number 102.5 under the format [<100]0.0;[>=100]"104+", which shows'
            " it as 104+",
            id="short of the cap",
        ),
        pytest.param(
            '0.0;"104+"',
            -1,
            "which shows a cap by a number's sign alone, not by a condition, so is"
            " not read as one",
            id="by its sign",
        ),
        pytest.param(
            '[<x]0.0;[>=104]"104+"',
            104,
            "whose condition [<x] compares with no number, so is not read",
            id="a condition of no number",
        ),
        pytest.param(
            '[<104][>0]0.0;[>=104]"104+"',
            104,
            "whose section [<104][>0]0.0 gives two conditions, so is not read",
            id="two conditions",
        ),
        pytest.param(
            '[<104 0.0;[>=104]"104+"',
            104,
            "whose section [<104 0.0 opens a [ it does not close, so is not read",
            id="a bracket not closed",
        ),
    ],
)
def test_a_number_a_cap_is_not_read_for_is_miscapped(
    code: str, value: float, why: str
) -> None:
    # For the build to fail, so no figure is read the file and its format
    # give otherwise, nor one under a format not read
    shown = shown_cap(code=code, value=value)

    assert isinstance(shown, Miscapped)
    assert why in shown.holds

import pytest

from fryer.clean.ons_periods import period_key
from fryer.core.period import Step, first_day


@pytest.mark.parametrize(
    ("label", "key", "step"),
    [
        ("1800", "1800", Step.YEAR),
        ("2024", "2024", Step.YEAR),
        ("1948 Q3", "1948-Q3", Step.QUARTER),
        ("2024 Q1", "2024-Q1", Step.QUARTER),
        ("2024 Q4", "2024-Q4", Step.QUARTER),
        ("1947 JUN", "1947-06", Step.MONTH),
        ("2024 JAN", "2024-01", Step.MONTH),
        ("2024 DEC", "2024-12", Step.MONTH),
    ],
)
def test_a_period_is_given_as_a_key_of_its_step(
    label: str, key: str, step: Step
) -> None:
    assert period_key(label=label) == key
    # So it reads back as a key of its step, as the plan writes them
    first_day(step=step, key=key)


def test_every_month_is_numbered_in_order() -> None:
    words = ["JAN", "FEB", "MAR", "APR", "MAY", "JUN"]
    words += ["JUL", "AUG", "SEP", "OCT", "NOV", "DEC"]

    keys = [period_key(label=f"2024 {word}") for word in words]

    assert keys == [f"2024-{month:02d}" for month in range(1, 13)]


def test_the_keys_of_one_step_sort_in_time_order() -> None:
    labels = ["2023 NOV", "2023 DEC", "2024 JAN", "2024 FEB"]

    keys = [period_key(label=label) for label in labels]

    assert keys == sorted(key for key in keys if key is not None)


@pytest.mark.parametrize(
    "label",
    [
        "Title",
        "CDID",
        "Release Date",
        "",
        "24",
        "02024",
        "0000",
        "2024-01",
        "2024-Q1",
        "2024 Q5",
        "2024 Q0",
        "2024 Jan",
        "2024 JANUARY",
        "2024  JAN",
        "2024 JAN ",
        " 2024",
        "2024 H1",
        "\uff12\uff10\uff12\uff14",
    ],
)
def test_anything_else_is_no_period(label: str) -> None:
    # Such as the labels of the series' metadata, or a period written otherwise
    assert period_key(label=label) is None

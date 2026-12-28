from datetime import date

import pytest

from fryer.core.period import (
    KeyFormatError,
    Span,
    Step,
    first_day,
    key_of,
    period_on,
    period_span,
)


@pytest.mark.parametrize(
    ("step", "key"),
    [
        (Step.YEAR, "0001"),
        (Step.YEAR, "9999"),
        (Step.QUARTER, "2024-Q1"),
        (Step.QUARTER, "2024-Q4"),
        (Step.MONTH, "2024-01"),
        (Step.MONTH, "2024-12"),
        (Step.DAY, "2024-02-29"),
    ],
)
def test_a_key_round_trips(step: Step, key: str) -> None:
    assert (
        key_of(
            step=step, period=period_on(step=step, day=first_day(step=step, key=key))
        )
        == key
    )


@pytest.mark.parametrize(
    ("day", "expected"),
    [
        (date(2026, 3, 31), ("2026", "2026-Q1", "2026-03", "2026-03-31")),
        (date(2026, 4, 1), ("2026", "2026-Q2", "2026-04", "2026-04-01")),
        (date(2026, 12, 31), ("2026", "2026-Q4", "2026-12", "2026-12-31")),
        (date(2027, 1, 1), ("2027", "2027-Q1", "2027-01", "2027-01-01")),
        (date(2028, 2, 29), ("2028", "2028-Q1", "2028-02", "2028-02-29")),
    ],
)
def test_a_day_falls_in_one_period_of_each_step(
    day: date, expected: tuple[str, str, str, str]
) -> None:
    keys = tuple(
        key_of(step=step, period=period_on(step=step, day=day)) for step in Step
    )

    assert keys == expected


@pytest.mark.parametrize("step", list(Step))
def test_keys_sort_in_time_order(step: Step) -> None:
    first = period_on(step=step, day=date(1999, 11, 28))
    keys = [key_of(step=step, period=period) for period in range(first, first + 40)]

    assert keys == sorted(keys)


@pytest.mark.parametrize(
    ("step", "key"),
    [
        (Step.YEAR, "0000"),
        (Step.YEAR, " 2024"),
        (Step.YEAR, "+2024"),
        (Step.YEAR, "1_995"),
        (Step.YEAR, "\uff12\uff10\uff12\uff14"),
        (Step.YEAR, "٢٠٢٠"),
        (Step.YEAR, "2024-01"),
        (Step.QUARTER, "2024-Q0"),
        (Step.QUARTER, "2024-Q5"),
        (Step.QUARTER, "2024-Q01"),
        (Step.QUARTER, "2024-q3"),
        (Step.QUARTER, "2024-3"),
        (Step.QUARTER, "2024-Q٣"),
        (Step.MONTH, "2024-5"),
        (Step.MONTH, "2024-13"),
        (Step.MONTH, "2024-00"),
        (Step.MONTH, "2024-"),
        (Step.MONTH, "2024-99999999999999999999"),
        (Step.QUARTER, "2024-Q99999999999999999999"),
        (Step.DAY, "20240531"),
        (Step.DAY, "2024-W01-1"),
        (Step.DAY, "2027-02-29"),
        (Step.DAY, "2024-05"),
    ],
)
def test_a_key_of_the_wrong_shape_is_refused(step: Step, key: str) -> None:
    with pytest.raises(KeyFormatError) as raised:
        first_day(step=step, key=key)

    assert f"{key!r} is not a {step} key, such as" in str(raised.value)


@pytest.mark.parametrize(
    ("key", "first", "last"),
    [
        ("2024", date(2024, 1, 1), date(2024, 12, 31)),
        ("2024-Q1", date(2024, 1, 1), date(2024, 3, 31)),
        ("2024-02", date(2024, 2, 1), date(2024, 2, 29)),
        ("2023-02", date(2023, 2, 1), date(2023, 2, 28)),
        ("2024-06-30", date(2024, 6, 30), date(2024, 6, 30)),
        ("9999", date(9999, 1, 1), date(9999, 12, 31)),
        ("9999-Q4", date(9999, 10, 1), date(9999, 12, 31)),
        ("9999-12", date(9999, 12, 1), date(9999, 12, 31)),
    ],
)
def test_a_key_spans_the_days_of_its_period(key: str, first: date, last: date) -> None:
    assert period_span(key=key) == Span(first=first, last=last)


@pytest.mark.parametrize("key", ["all", "E09000001", "2024-5", ""])
def test_a_key_that_names_no_period_spans_nothing(key: str) -> None:
    assert period_span(key=key) is None

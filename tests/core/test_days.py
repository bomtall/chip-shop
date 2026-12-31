from datetime import date

import pytest

from fryer.core.days import day_of


def test_a_day_written_as_iso_8601_writes_it_is_that_day() -> None:
    assert day_of(text="2025-07-01") == date(2025, 7, 1)


@pytest.mark.parametrize(
    "text",
    [
        pytest.param("20250701", id="its digits alone"),
        pytest.param("2025-W27-2", id="a week's day"),
        pytest.param("2025-7-1", id="no zeros"),
        pytest.param("2025-07-01T00:00:00", id="a time after it"),
        pytest.param("2025-02-30", id="no such day"),
        pytest.param("Jul 2025", id="a month"),
    ],
)
def test_any_other_text_is_no_day(text: str) -> None:
    assert day_of(text=text) is None

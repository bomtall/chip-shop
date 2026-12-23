import pytest
from pydantic import ValidationError

from fryer.core.period import KeyFormatError
from fryer.run.key_filter import EVERY_KEY, KeyFilter, period_bound
from fryer.store.interface import KeyRef

RAW = "raw.example.sales"
SALES = "example.sales"


def _asked(*, asked: KeyFilter, keys: list[str]) -> list[str]:
    return [key for key in keys if asked.asks(ref=KeyRef(asset=SALES, key=key))]


def test_every_key_asks_for_every_key_of_every_asset() -> None:
    assert EVERY_KEY.asks(ref=KeyRef(asset=RAW, key="1995"))
    assert EVERY_KEY.asks(ref=KeyRef(asset=SALES, key="all"))


def test_only_the_assets_named_are_asked_for() -> None:
    asked = KeyFilter(assets=frozenset({SALES}), first=None, last=None)

    assert asked.asks(ref=KeyRef(asset=SALES, key="2024"))
    assert not asked.asks(ref=KeyRef(asset=RAW, key="2024"))


def test_a_range_takes_both_ends() -> None:
    asked = KeyFilter(assets=None, first="2020", last="2022")

    assert _asked(asked=asked, keys=["2019", "2020", "2021", "2022", "2023"]) == [
        "2020",
        "2021",
        "2022",
    ]


@pytest.mark.parametrize(
    ("first", "last", "taken"),
    [
        # The last year takes every month and day in it
        ("2020", "2022", ["2020", "2020-01", "2020-06", "2020-06-30", "2022-12"]),
        # A month takes the year it falls in, and the days in it
        ("2020-06", None, ["2020", "2020-06", "2020-06-30", "2022-12", "2023"]),
        (None, "2020-06", ["2019-12", "2020", "2020-01", "2020-06", "2020-06-30"]),
        ("2020-06", "2020-06", ["2020", "2020-06", "2020-06-30"]),
    ],
)
def test_a_bound_is_taken_as_the_period_it_names(
    first: str | None, last: str | None, taken: list[str]
) -> None:
    keys = ["2019-12", "2020", "2020-01", "2020-06", "2020-06-30", "2022-12", "2023"]

    assert (
        _asked(asked=KeyFilter(assets=None, first=first, last=last), keys=keys) == taken
    )


def test_assets_and_a_range_are_both_asked() -> None:
    asked = KeyFilter(assets=frozenset({RAW}), first="2024", last=None)

    assert asked.asks(ref=KeyRef(asset=RAW, key="2025"))
    assert not asked.asks(ref=KeyRef(asset=RAW, key="2023"))
    assert not asked.asks(ref=KeyRef(asset=SALES, key="2025"))


def test_a_key_that_names_no_period_is_in_no_range() -> None:
    # As a region code or a version, whatever it starts with
    asked = KeyFilter(assets=None, first="2020", last="2020")
    keys = ["2020", "2020-Q1", "20201", "2020x", "BUC", "2.0.2"]

    assert _asked(asked=asked, keys=keys) == ["2020", "2020-Q1"]
    assert _asked(asked=KeyFilter(assets=None, first="2020", last=None), keys=keys) == [
        "2020",
        "2020-Q1",
    ]
    # Asked for by its asset alone, it is asked for
    assert (
        _asked(
            asked=KeyFilter(assets=frozenset({SALES}), first=None, last=None), keys=keys
        )
        == keys
    )


@pytest.mark.parametrize(
    ("first", "last", "taken"),
    [
        # A quarter takes the months and days in it, and the year it falls in
        ("2020-Q2", "2020-Q2", ["2020", "2020-Q2", "2020-04", "2020-06", "2020-06-30"]),
        (
            "2020-Q2",
            None,
            ["2020", "2020-Q2", "2020-04", "2020-06", "2020-06-30", "2020-12"],
        ),
        (None, "2020-Q1", ["2019-12", "2020", "2020-03"]),
        # A day takes the month, quarter and year it falls in
        ("2020-06-30", "2020-06-30", ["2020", "2020-Q2", "2020-06", "2020-06-30"]),
    ],
)
def test_a_bound_of_one_step_takes_keys_of_another_by_their_days(
    first: str | None, last: str | None, taken: list[str]
) -> None:
    keys = [
        "2019-12",
        "2020",
        "2020-Q2",
        "2020-03",
        "2020-04",
        "2020-06",
        "2020-06-30",
        "2020-12",
    ]

    assert _asked(asked=KeyFilter(assets=None, first=first, last=last), keys=keys) == [
        key for key in keys if key in taken
    ]


@pytest.mark.parametrize("last", ["9999", "9999-Q4", "9999-12", "9999-12-31"])
def test_a_period_at_the_calendars_end_ends_with_it(last: str) -> None:
    asked = KeyFilter(assets=None, first=last, last=last)

    assert _asked(asked=asked, keys=["9998-12-31", "9999-12-31"]) == ["9999-12-31"]


@pytest.mark.parametrize("bound", ["all", "2013-1", "BUC"])
def test_a_bound_that_is_no_period_is_refused(bound: str) -> None:
    with pytest.raises(ValidationError) as raised:
        KeyFilter(assets=None, first=bound, last=None)

    assert "is not a period" in str(raised.value)


@pytest.mark.parametrize("text", ["2020", "2020-Q2", "2020-06", "2020-06-30"])
def test_a_whole_period_is_a_bound(text: str) -> None:
    assert period_bound(text=text) == text


@pytest.mark.parametrize("text", ["", "all", "2013-1", "2020-Q5", "2020-6-30"])
def test_part_of_a_period_is_no_bound(text: str) -> None:
    with pytest.raises(KeyFormatError) as raised:
        period_bound(text=text)

    assert f"{text!r} is not a period" in str(raised.value)


@pytest.mark.parametrize(("first", "last"), [("2024", "2013"), ("2013-06", "2013-05")])
def test_a_range_that_starts_after_it_ends_is_backwards(first: str, last: str) -> None:
    assert KeyFilter(assets=None, first=first, last=last).backwards()


@pytest.mark.parametrize(
    ("first", "last"),
    [
        ("2013", "2024"),
        # The rest of 2022
        ("2022-06", "2022"),
        ("2024", None),
        (None, "2013"),
    ],
)
def test_a_range_that_ends_where_it_starts_or_later_is_not_backwards(
    first: str | None, last: str | None
) -> None:
    assert not KeyFilter(assets=None, first=first, last=last).backwards()

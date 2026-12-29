from typing import TYPE_CHECKING

import pytest

from fryer.core.load import DeclarationError, load_declaration
from fryer.core.vocabulary import ColumnKind, of_kind
from tests.core.declarations import MINIMAL, write_declaration

if TYPE_CHECKING:
    from pathlib import Path

ID = '[table.columns.id]\ndtype = "str"\n'
MEDIAN = "bounds = { median = [1, 9] }\n"


def _load(*, tmp_path: Path, text: str) -> str:
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)
    with pytest.raises(DeclarationError) as raised:
        load_declaration(path=path)
    return str(raised.value)


def _columns(*, columns: str) -> str:
    return MINIMAL.replace(ID, ID + "\n" + columns, 1)


def test_a_kind_is_one_word(tmp_path: Path) -> None:
    text = _columns(
        columns='[table.columns.postcode]\ndtype = "str"\nkind = "postcode"\n'
    )
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    table = load_declaration(path=path).table

    assert table is not None
    assert table.columns["postcode"].kind == ColumnKind.POSTCODE
    assert of_kind(table=table, kind=ColumnKind.POSTCODE) == ("postcode",)
    assert of_kind(table=table, kind=ColumnKind.LATITUDE) == ()


def test_an_unknown_kind_is_refused(tmp_path: Path) -> None:
    text = _columns(columns='[table.columns.code]\ndtype = "str"\nkind = "zip_code"\n')

    problems = _load(tmp_path=tmp_path, text=text)

    assert "table.columns.code.kind: zip_code is not a kind: identifier," in problems


@pytest.mark.parametrize(
    ("column", "expected"),
    [
        ('dtype = "str"\nkind = "money_gbp"', "a money_gbp column holds f64 or i64"),
        ('dtype = "f64"\ndigits = 9\nkind = "identifier"', "holds i64, not f64"),
        ('dtype = "i64"\nkind = "postcode"', "a postcode column holds str, not i64"),
        ('dtype = "str"\nkind = "event_date"', "holds date or datetime, not str"),
    ],
    ids=["money as text", "a float identifier", "a number postcode", "a text date"],
)
def test_a_kind_on_the_wrong_dtype_is_refused(
    tmp_path: Path, column: str, expected: str
) -> None:
    text = _columns(columns=f"[table.columns.value]\n{column}\n")

    assert expected in _load(tmp_path=tmp_path, text=text)


def test_bounds_load_as_plan_writes_them(tmp_path: Path) -> None:
    text = _columns(columns=f'[table.columns.price]\ndtype = "i64"\n{MEDIAN}')
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    table = load_declaration(path=path).table

    assert table is not None
    assert table.columns["price"].bounds == {"median": (1, 9)}


@pytest.mark.parametrize(
    ("dtype", "bounds", "expected"),
    [
        ('"str"', MEDIAN, "price.bounds: bounds judge the statistics of a number"),
        ('"i64"\nkind = "identifier"', MEDIAN, "bounds judge the statistics"),
        ('"i64"', MEDIAN.replace("median", "mode"), "mode is not a statistic: mean,"),
        ('"i64"', MEDIAN.replace("[1, 9]", "[10, 9]"), "10.0 is above 9.0"),
        ('"i64"', MEDIAN.replace("[1, 9]", "[1]"), "price.bounds.median.1"),
    ],
    ids=[
        "on text",
        "on an identifier",
        "an unknown statistic",
        "low above high",
        "a bound left out",
    ],
)
def test_bad_bounds_are_refused(
    tmp_path: Path, dtype: str, bounds: str, expected: str
) -> None:
    text = _columns(columns=f"[table.columns.price]\ndtype = {dtype}\n{bounds}")

    assert expected in _load(tmp_path=tmp_path, text=text)


DATED = _columns(
    columns='[table.columns.sold_on]\ndtype = "date"\nkind = "event_date"\n'
)


def _with_suites(*, text: str, suites: str) -> str:
    return text.replace(
        'primary_key = ["id"]', f'primary_key = ["id"]\nsuites = {suites}'
    )


def test_a_suite_is_one_word(tmp_path: Path) -> None:
    text = _with_suites(text=DATED, suites='["monthly_series"]')
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    table = load_declaration(path=path).table

    assert table is not None
    assert table.suites == ("monthly_series",)


@pytest.mark.parametrize(
    ("text", "suites", "expected"),
    [
        (DATED, '["weekly_series"]', "weekly_series is not a suite: daily_series,"),
        (DATED, '["yearly_series", "yearly_series"]', "one suite at most, not 2"),
        (DATED, '["daily_series", "monthly_series"]', "one suite at most, not 2"),
        (
            MINIMAL,
            '["daily_series"]',
            (
                "table.suites: daily_series judge the event_date columns, and the"
                " table has none"
            ),
        ),
    ],
    ids=[
        "an unknown suite",
        "a suite twice",
        "two series",
        "a series without dates",
    ],
)
def test_bad_suites_are_refused(
    tmp_path: Path, text: str, suites: str, expected: str
) -> None:
    text = _with_suites(text=text, suites=suites)

    assert expected in _load(tmp_path=tmp_path, text=text)


def test_every_problem_is_listed_at_once(tmp_path: Path) -> None:
    text = _with_suites(
        text=_columns(columns='[table.columns.code]\ndtype = "str"\nkind = "zip"\n'),
        suites='["weekly_series"]',
    )

    problems = _load(tmp_path=tmp_path, text=text).splitlines()

    kinds = (
        "identifier, money_gbp, event_date, postcode, lsoa_code,"
        " lsoa_or_data_zone, gss_code, latitude, longitude, easting"
    )
    suites = "daily_series, monthly_series, yearly_series"
    assert problems[1:] == [
        f"  table.columns.code.kind: zip is not a kind: {kinds}, northing, share",
        f"  table.suites: weekly_series is not a suite: {suites}",
        (
            "  table.suites: weekly_series judge the event_date columns, and the"
            " table has none"
        ),
    ]

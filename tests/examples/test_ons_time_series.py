import csv
import io
from typing import TYPE_CHECKING

import pytest

from fryer.core.fetch_pattern import FetchPattern
from fryer.core.period import Step, first_day
from tests.examples.golden import (
    ASSETS,
    build,
    collected,
    declaration,
    declared_table,
    every_key,
    fixtures,
    read_golden,
)

if TYPE_CHECKING:
    from pathlib import Path

SERIES = [
    asset
    for asset in ASSETS
    if (source := declaration(asset=asset).source) is not None
    and source.fetch == FetchPattern.ONS_TIME_SERIES
]
PRICES = "ons.consumer_price_inflation"
# The labels of each series' metadata, as every dataset gives them, in order
LABELS = ["Title", "CDID", "PreUnit", "Unit", "Release Date", "Next release"]
LABELS += ["Important Notes"]
# None of the 9,244 series of the six datasets had a 0 or a 1 in its id on
# 2026-12-25, so no fixture series, each starting with a 0, is a real one
FAKE_ID = "0"
FAKE_TITLE = "Synthetic "


def _rows(*, path: Path) -> list[list[str]]:
    with path.open(encoding="utf-8", newline="") as file:
        return list(csv.reader(file, strict=True))


def _text(*, rows: list[list[str]]) -> str:
    # Every field quoted, empty ones too, and a line feed after each row
    written = io.StringIO(newline="")
    csv.writer(written, quoting=csv.QUOTE_ALL, lineterminator="\n").writerows(rows)
    return written.getvalue()


def _fixture(*, asset: str) -> Path:
    (path,) = fixtures(asset=asset).values()
    return path


def _built(*, asset: str, rows: list[list[str]], tmp_path: Path) -> str:
    path = tmp_path / _fixture(asset=asset).name
    path.write_text(_text(rows=rows), encoding="utf-8", newline="")
    return build(asset=asset, key=path.stem, raw=path, location=tmp_path / "store")


def test_the_six_time_series_datasets_are_read_alike() -> None:
    assert SERIES == [
        "ons.claimant_count_and_vacancies",
        "ons.consumer_price_inflation",
        "ons.labour_market_statistics",
        "ons.national_balance_sheet",
        "ons.producer_price_inflation",
        "ons.retail_sales",
    ]


def test_each_declares_the_same_table_but_for_its_bounds() -> None:
    # A copy in each declaration, as a declaration cannot leave its columns to
    # its pattern; so a change to one is made to every one
    tables = {
        asset: declared_table(asset=asset).model_dump(
            exclude={"columns": {"__all__": {"bounds"}}}
        )
        for asset in SERIES
    }

    assert all(table == tables[PRICES] for table in tables.values())


@pytest.mark.parametrize("asset", SERIES)
def test_the_fixture_has_no_real_rows(asset: str) -> None:
    values = every_key(asset=asset)

    assert all(each.startswith(FAKE_ID) for each in values["series_id"])
    assert all(each.startswith(FAKE_TITLE) for each in values["title"])


@pytest.mark.parametrize("asset", SERIES)
def test_the_fixture_is_written_as_the_source_writes_it(asset: str) -> None:
    # Every field quoted and a line feed after each row, as the real files were
    path = _fixture(asset=asset)
    rows = _rows(path=path)

    assert path.read_text(encoding="utf-8") == _text(rows=rows)
    assert [row[0] for row in rows[: len(LABELS)]] == LABELS


@pytest.mark.parametrize("asset", SERIES)
def test_every_value_of_the_fixture_is_a_row(asset: str) -> None:
    rows = _rows(path=_fixture(asset=asset))
    written = [field for row in rows[len(LABELS) :] for field in row[1:] if field]

    values = every_key(asset=asset)

    assert len(values) == len(written)
    assert values["value"].null_count() == 0


@pytest.mark.parametrize("asset", SERIES)
def test_each_period_is_a_key_of_its_step(asset: str) -> None:
    periods = every_key(asset=asset)["period"]

    for period in periods:
        step = (
            Step.QUARTER
            if "Q" in period
            else Step.MONTH
            if "-" in period
            else Step.YEAR
        )
        first_day(step=step, key=period)


@pytest.mark.parametrize("asset", SERIES)
def test_the_series_may_come_in_any_order(tmp_path: Path, asset: str) -> None:
    rows = _rows(path=_fixture(asset=asset))
    reversed_series = [[row[0], *reversed(row[1:])] for row in rows]

    content = _built(asset=asset, rows=reversed_series, tmp_path=tmp_path)

    assert content == read_golden(asset=asset).content[_fixture(asset=asset).stem]


def test_a_series_added_or_dropped_needs_no_change_to_the_declaration(
    tmp_path: Path,
) -> None:
    # A series is rows, not a column, so a release that drops one and adds
    # another builds with the same declaration
    rows = _rows(path=_fixture(asset=PRICES))
    dropped = rows[1][-1]
    added = ["Synthetic CPI INDEX 01: ADDED 2015=100", "0A2H", "", "%"]
    added += [rows[4][1], rows[5][1], ""]
    added += ["100.0" for _ in rows[len(LABELS) :]]
    path = tmp_path / _fixture(asset=PRICES).name
    released = [[*row[:-1], field] for row, field in zip(rows, added, strict=True)]
    path.write_text(_text(rows=released), encoding="utf-8", newline="")

    values = collected(asset=PRICES, key="mm23", raw=path)

    ids = set(values["series_id"])
    assert "0A2H" in ids
    assert dropped not in ids
    assert len(values.filter(series_id="0A2H")) == len(rows) - len(LABELS)


def test_a_change_to_one_value_changes_the_hash(tmp_path: Path) -> None:
    rows = _rows(path=_fixture(asset=PRICES))
    last = rows[-1]
    rows[-1] = [last[0], str(float(last[1]) + 0.1), *last[2:]]

    content = _built(asset=PRICES, rows=rows, tmp_path=tmp_path)

    assert content != read_golden(asset=PRICES).content["mm23"]

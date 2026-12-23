import csv
import io
from typing import TYPE_CHECKING

import polars as pl

from tests.examples.golden import build, every_key, fixtures, read_golden

if TYPE_CHECKING:
    from pathlib import Path

ASSET = "dfe.key_stage_4_school_performance"
KEY = "2.0.2"
# Above every number given to a school so far, so no fixture row is a real school
FAKE_URNS = 999_000
FAKE_NAME = "Example School"
# Codes of the form local authorities have, but past the last one given
FAKE_LA_CODES = frozenset({"E09999998", "E09999999"})
# What the source writes in place of a measure: held back, of low reliability,
# and not applicable
MARKERS = frozenset({"c", "u", "z"})
# The measures are the columns from this one on
FIRST_MEASURE = "pupil_count"


def _rows(*, path: Path) -> list[list[str]]:
    text = path.read_text(encoding="utf-8")
    return list(csv.reader(io.StringIO(text, newline="")))


def _write(*, path: Path, rows: list[list[str]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as file:
        csv.writer(file, lineterminator="\r\n").writerows(rows)


def test_the_fixture_has_no_real_rows() -> None:
    schools = every_key(asset=ASSET)

    assert all(urn > FAKE_URNS for urn in schools["school_urn"])
    assert all(name.startswith(FAKE_NAME) for name in schools["school_name"])
    assert set(schools["new_la_code"]) <= FAKE_LA_CODES


def test_a_key_holds_the_three_latest_academic_years() -> None:
    schools = every_key(asset=ASSET)

    assert set(schools["time_period"]) == {"202324", "202425", "202526"}


def test_measures_are_kept_as_written_markers_and_all() -> None:
    schools = every_key(asset=ASSET)
    first = schools.columns.index(FIRST_MEASURE)
    written = schools.select(schools.columns[first:])
    measures = written.unpivot()

    assert set(written.schema.values()) == {pl.String}
    assert set(measures["value"]) >= MARKERS
    assert measures["value"].null_count() == 0


def test_columns_are_read_by_name_so_their_order_in_the_file_does_not_matter(
    tmp_path: Path,
) -> None:
    rows = _rows(path=fixtures(asset=ASSET)[KEY])
    swapped = tmp_path / "swapped.csv"
    _write(path=swapped, rows=[[row[1], row[0], *row[2:]] for row in rows])

    content = build(asset=ASSET, key="2.0.2", raw=swapped, location=tmp_path / "store")

    assert content == read_golden(asset=ASSET).content[KEY]


def test_a_change_to_one_field_of_the_fixture_changes_its_hash(
    tmp_path: Path,
) -> None:
    rows = _rows(path=fixtures(asset=ASSET)[KEY])
    column = rows[0].index(FIRST_MEASURE)
    rows[1][column] = str(int(rows[1][column]) + 1)
    changed = tmp_path / "changed.csv"
    _write(path=changed, rows=rows)

    content = build(asset=ASSET, key="2.0.2", raw=changed, location=tmp_path / "store")

    assert content != read_golden(asset=ASSET).content[KEY]

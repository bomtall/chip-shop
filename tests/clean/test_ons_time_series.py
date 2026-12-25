import csv
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.clean.error import CleanError
from fryer.clean.ons_time_series import PERIOD, VALUE, scan_time_series

if TYPE_CHECKING:
    from pathlib import Path

# Two synthetic series, as the ONS lays a time series dataset out: a column
# each, the rows of their metadata, then a row a period
HEADING = [
    ["Title", "Synthetic index", "Synthetic rate, of change"],
    ["CDID", "0A2B", "0A2C"],
    ["Unit", "Index, base year = 100", "%"],
]
PERIODS = [
    ["2024", "101.5", ""],
    ["2024 Q4", "102.0", "-0.4"],
    ["2024 DEC", "", "0.0"],
]
ROWS = [*HEADING, *PERIODS]
EITHER = pytest.mark.parametrize(
    "quotes_empty_fields", [True, False], ids=["quoted", "not quoted"]
)


def _write(*, directory: Path, rows: list[list[str]]) -> Path:
    # Every field quoted, empty ones too, and a line feed after each row, as the
    # ONS writes them
    path = directory / "series.csv"
    with path.open("w", encoding="utf-8", newline="") as file:
        csv.writer(file, quoting=csv.QUOTE_ALL, lineterminator="\n").writerows(rows)
    return path


def _text(*, directory: Path, text: str) -> Path:
    path = directory / "series.csv"
    path.write_text(text, encoding="utf-8", newline="")
    return path


def _read(*, path: Path, quotes_empty_fields: bool = True) -> pl.DataFrame:
    frame = scan_time_series(path=path, quotes_empty_fields=quotes_empty_fields)
    return frame.collect().sort("CDID", PERIOD)


@EITHER
def test_each_value_is_a_row_with_its_series_and_period(
    tmp_path: Path, *, quotes_empty_fields: bool
) -> None:
    path = _write(directory=tmp_path, rows=ROWS)

    read = _read(path=path, quotes_empty_fields=quotes_empty_fields)

    names = ["Title", "CDID", "Unit", PERIOD, VALUE]
    assert read.schema == pl.Schema(dict.fromkeys(names, pl.String))
    assert read.rows() == [
        ("Synthetic index", "0A2B", "Index, base year = 100", "2024", "101.5"),
        ("Synthetic index", "0A2B", "Index, base year = 100", "2024-Q4", "102.0"),
        ("Synthetic rate, of change", "0A2C", "%", "2024-12", "0.0"),
        ("Synthetic rate, of change", "0A2C", "%", "2024-Q4", "-0.4"),
    ]


def test_a_field_of_metadata_left_empty_is_null(tmp_path: Path) -> None:
    rows = [*HEADING, ["PreUnit", "£", ""], *PERIODS]
    path = _write(directory=tmp_path, rows=rows)

    read = _read(path=path)

    assert dict(read.select("CDID", "PreUnit").unique().rows()) == {
        "0A2B": "£",
        "0A2C": None,
    }


def test_a_series_with_no_value_has_no_row(tmp_path: Path) -> None:
    empty = ["Synthetic empty", "0A2D", "%", "", "", ""]
    rows = [[*row, extra] for row, extra in zip(ROWS, empty, strict=True)]
    with_it = _read(path=_write(directory=tmp_path, rows=rows))

    without = _read(path=_write(directory=tmp_path, rows=ROWS))

    assert with_it.equals(without)


def test_a_line_break_or_quote_in_a_field_is_kept(tmp_path: Path) -> None:
    rows = [*HEADING, ["Important Notes", 'Rebased, "spliced"\non', ""], *PERIODS]
    path = _write(directory=tmp_path, rows=rows)

    read = _read(path=path)

    assert set(read["Important Notes"].drop_nulls()) == {'Rebased, "spliced"\non'}


def test_the_series_and_periods_need_not_be_in_order(tmp_path: Path) -> None:
    swapped = [[row[0], row[2], row[1]] for row in ROWS]
    path = _write(directory=tmp_path, rows=[*swapped[:3], *reversed(swapped[3:])])

    assert _read(path=path).equals(_read(path=_write(directory=tmp_path, rows=ROWS)))


def test_a_file_with_no_series_is_refused(tmp_path: Path) -> None:
    path = _write(directory=tmp_path, rows=[[row[0]] for row in ROWS])

    with pytest.raises(CleanError) as raised:
        scan_time_series(path=path, quotes_empty_fields=True)

    assert "no column of a series" in str(raised.value)


def test_a_file_with_no_period_is_refused(tmp_path: Path) -> None:
    # As a download cut off after the metadata
    path = _write(directory=tmp_path, rows=HEADING)

    with pytest.raises(CleanError) as raised:
        scan_time_series(path=path, quotes_empty_fields=True)

    assert "no row of a period" in str(raised.value)


def test_a_file_with_no_metadata_is_refused(tmp_path: Path) -> None:
    path = _write(directory=tmp_path, rows=PERIODS)

    with pytest.raises(CleanError) as raised:
        scan_time_series(path=path, quotes_empty_fields=True)

    assert "no row of the series' metadata" in str(raised.value)


@pytest.mark.parametrize(
    ("heading", "reason"),
    [
        (
            [*HEADING, ["", "a", "b"]],
            "a row of the series' metadata has no label",
        ),
        (
            [*HEADING, ["Unit", "a", "b"]],
            "more than one row of the series' metadata is labelled Unit",
        ),
        (
            [*HEADING, [PERIOD, "a", "b"]],
            "metadata is labelled period, a name the reader adds",
        ),
        (
            [*HEADING, [VALUE, "a", "b"]],
            "metadata is labelled value, a name the reader adds",
        ),
    ],
    ids=["no label", "a label twice", "period", "value"],
)
def test_metadata_whose_labels_do_not_name_columns_is_refused(
    tmp_path: Path, heading: list[list[str]], reason: str
) -> None:
    path = _write(directory=tmp_path, rows=[*heading, *PERIODS])

    with pytest.raises(CleanError) as raised:
        scan_time_series(path=path, quotes_empty_fields=True)

    assert reason in str(raised.value)


@pytest.mark.parametrize(
    ("label", "shown"),
    [("2024-12", "'2024-12'"), ("Source", "'Source'"), ("", "''")],
    ids=["a period written otherwise", "metadata after the periods", "no label"],
)
def test_a_row_among_the_periods_that_is_no_period_is_refused(
    tmp_path: Path, label: str, shown: str
) -> None:
    rows = [*ROWS, [label, "1.0", "2.0"]]
    path = _write(directory=tmp_path, rows=rows)

    with pytest.raises(CleanError) as raised:
        scan_time_series(path=path, quotes_empty_fields=True)

    assert f"a row among the periods is labelled {shown}" in str(raised.value)


@pytest.mark.parametrize(
    "row",
    ['"2025","1.0"\n', '"2025",,"2.0"\n', '"Source",,"b"\n'],
    ids=["short", "a value not quoted", "metadata not quoted"],
)
def test_a_field_gone_missing_is_refused_where_every_field_is_quoted(
    tmp_path: Path, row: str
) -> None:
    text = _write(directory=tmp_path, rows=ROWS).read_text(encoding="utf-8")
    path = _text(directory=tmp_path, text=text + row)

    with pytest.raises(CleanError) as raised:
        scan_time_series(path=path, quotes_empty_fields=True)

    assert "fewer than the 3 fields of the first, or an empty one not" in str(
        raised.value
    )


def test_a_field_gone_missing_is_no_value_where_empty_fields_are_not_quoted(
    tmp_path: Path,
) -> None:
    # The raw validators judge the width of every row before it is built
    text = _write(directory=tmp_path, rows=ROWS).read_text(encoding="utf-8")
    path = _text(directory=tmp_path, text=text + '"2025","1.0"\n"2026",,"2.0"\n')

    read = _read(path=path, quotes_empty_fields=False)

    assert read.filter(pl.col(PERIOD) >= "2025").select("CDID", PERIOD).rows() == [
        ("0A2B", "2025"),
        ("0A2C", "2026"),
    ]


def test_a_value_is_kept_as_written_for_the_cleaning_to_cast(tmp_path: Path) -> None:
    rows = [*HEADING, ["2024", "x", "1e3"]]
    path = _write(directory=tmp_path, rows=rows)

    assert set(_read(path=path)[VALUE]) == {"x", "1e3"}

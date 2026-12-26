from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.ons_periods import period_key
from fryer.clean.written import empty_is_null

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

# The names of the two columns the reader adds to the labels of the series'
# metadata: the period of a value, as a key, and the value as written
PERIOD = "period"
VALUE = "value"
ADDED = (PERIOD, VALUE)
# Each value's series, by its column in the file, and its text, while the
# file is turned long; neither name is kept, so no label can clash with one
_PLACE = "place"
_TEXT = "text"
# Whether a row has a field missing, beside its label
_MISSING = "missing"
NO_PERIOD = "a year as 2024, a quarter as 2024 Q1 or a month as 2024 JAN"


def scan_time_series(*, path: Path, quotes_empty_fields: bool) -> pl.LazyFrame:
    """Read an ONS time series dataset as one row for each value it holds.

    The file is wide, a column per series after a first column of labels: a
    row per field of each series' metadata, the first its title, labelled as
    Title, CDID and Unit are, then a row per period, a year, a quarter or a
    month, holding each series' value in it, empty where it has none. A row
    of the result is one value, with its series' metadata as text in columns
    named by their labels, its period and the value, so a series a release
    adds or drops is rows, not a column, and a field of metadata the ONS adds
    is a column, which the cleaning refuses until it is declared. Every field
    is read as text, for clean_table to cast. Only the labels, one a row, and
    the rows of metadata, a field a series, are collected as it is read; the
    values stay lazy.
    """
    raw = pl.scan_csv(path, has_header=False, infer_schema=False, glob=False)
    names = raw.collect_schema().names()
    label, series = names[0], names[1:]
    if not series:
        msg = "the file has no column of a series after its labels"
        raise CleanError(msg)
    labels = _labels(
        raw=raw, label=label, fields=len(names), quotes_empty_fields=quotes_empty_fields
    )
    read = raw.select(empty_is_null(name=name) for name in names)
    first = _first_period(labels=labels)
    heading = _heading(labels=labels[:first])
    periods = _periods(labels=labels[first:])
    metadata = read.slice(0, first).collect()
    values = (
        read.slice(first)
        .unpivot(index=label, on=series, variable_name=_PLACE, value_name=_TEXT)
        .filter(pl.col(_TEXT).is_not_null())
    )
    return values.select(
        *(
            pl.col(_PLACE)
            .replace_strict(
                dict(zip(series, metadata.row(row)[1:], strict=True)),
                return_dtype=pl.String,
            )
            .alias(name)
            for row, name in enumerate(heading)
        ),
        pl.col(label).replace_strict(periods, return_dtype=pl.String).alias(PERIOD),
        pl.col(_TEXT).alias(VALUE),
    )


def _labels(
    *, raw: pl.LazyFrame, label: str, fields: int, quotes_empty_fields: bool
) -> list[str | None]:
    # Read in one pass with whether each row is whole. Polars reads a field
    # missing from a short row as null, and one empty and not quoted too,
    # while a quoted empty field is text, so where the source quotes every
    # field a null went missing, and fails the build, as in written_fields.
    # That judges a row once for each of its fields, thousands of times over
    # for thousands of series, so a row is judged here once
    rows = raw.select(
        empty_is_null(name=label), pl.any_horizontal(pl.all().is_null()).alias(_MISSING)
    ).collect()
    if quotes_empty_fields and rows[_MISSING].any():
        msg = (
            f"a row has fewer than the {fields} fields of the first, or an empty"
            " one not quoted"
        )
        raise CleanError(msg)
    return rows[label].to_list()


def _first_period(*, labels: Sequence[str | None]) -> int:
    # The rows before it are the series' metadata, as many as the ONS gives
    first = next(
        (
            row
            for row, each in enumerate(labels)
            if each is not None and period_key(label=each) is not None
        ),
        None,
    )
    if first is None:
        msg = f"the file has no row of a period, {NO_PERIOD}"
        raise CleanError(msg)
    if first == 0:
        msg = "the file has no row of the series' metadata before its periods"
        raise CleanError(msg)
    return first


def _heading(*, labels: Sequence[str | None]) -> list[str]:
    # The labels of the metadata rows, each the name of a column
    named = [each for each in labels if each is not None]
    if len(named) != len(labels):
        msg = "a row of the series' metadata has no label"
        raise CleanError(msg)
    repeated = sorted({each for each in named if named.count(each) > 1})
    if repeated:
        msg = (
            "more than one row of the series' metadata is labelled"
            f" {', '.join(repeated)}"
        )
        raise CleanError(msg)
    clashing = [each for each in named if each in ADDED]
    if clashing:
        msg = (
            f"a row of the series' metadata is labelled {', '.join(clashing)}, a"
            " name the reader adds"
        )
        raise CleanError(msg)
    return named


def _periods(*, labels: Sequence[str | None]) -> dict[str, str]:
    # Every row from the first period on is a period, each by its key
    keys: dict[str, str] = {}
    for each in labels:
        key = None if each is None else period_key(label=each)
        if each is None or key is None:
            msg = f"a row among the periods is labelled {each or ''!r}, not {NO_PERIOD}"
            raise CleanError(msg)
        keys[each] = key
    return keys

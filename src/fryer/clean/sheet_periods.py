from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.core.sheet_layout import ADDED, PERIOD, VALUE

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.core.declaration import Table

# A period's header cell may give notes after the period, each in square
# brackets, as 2015 [r] [note 5], which come and go between releases as a
# figure is revised or a note renumbered, so the period is read without them;
# as is a cell of a column of periods that gives them, as Aug 2026 [r]
NOTE_OPENS = "["
NOTE_CLOSES = "]"
# What holds a period's header cell, for a refusal to name
HEADER_HOLDER = "the table's header"


def period_rows(*, table: Table, raw: pl.LazyFrame) -> pl.LazyFrame:
    """Read a table of a column per period as a row for each id and period.

    The id columns are those the table declares, but its period and value,
    each found by any of its names, wherever it is in the header; every other
    header cell names a period, as its text reads less the notes in square
    brackets after it, so a release that adds a period adds rows, and one
    that adds a note to a period reads it as before, and neither needs a
    change to the declaration. A row of the result holds a row's id columns,
    the period, and the value in that period's cell, as text, for clean_table
    to cast and to make the markers the value declares null. A cell left
    empty is no value, so has no row, and a table with no value in any
    period's cell, which would have no row at all, fails, as a header with no
    rows does. An id column missing, or renamed, fails in clean_table, as any
    declared column missing does; its header cell is read as a period until
    then.
    """
    ids = id_headers(table=table)
    heading = raw.collect_schema().names()
    periods = _periods(heading=heading, ids=ids)
    _refuse_no_value(raw=raw, headers=list(periods))
    return (
        raw.unpivot(
            index=[name for name in heading if name in ids],
            on=list(periods),
            variable_name=PERIOD,
            value_name=VALUE,
        )
        .filter(pl.col(VALUE).is_not_null())
        .with_columns(pl.col(PERIOD).replace_strict(periods))
    )


def id_headers(*, table: Table) -> frozenset[str]:
    """Each header cell an id column may be read from, by any of its names.

    Every column the table declares but the period and value the reader adds,
    so a table of period columns reads every other header cell as a period.
    """
    return frozenset(
        each
        for name, names in table.read_names().items()
        if name not in ADDED
        for each in names
    )


def _periods(*, heading: Sequence[str], ids: frozenset[str]) -> dict[str, str]:
    # Each period's header cell, and the period it names
    headers = [name for name in heading if name not in ids]
    if not headers:
        msg = (
            "the table's header has no period column: each of its cells names an"
            " id column the table declares"
        )
        raise CleanError(msg)
    periods = {
        header: period_of(text=header, holder=HEADER_HOLDER) for header in headers
    }
    # A table already long, with a column of each, is no table of periods
    clashing = [
        f"{period}, headed {header}"
        for header, period in periods.items()
        if period in ADDED
    ]
    if clashing:
        msg = (
            "the table's header has a period of a name the reader gives a column"
            f" it adds: {'; '.join(clashing)}"
        )
        raise CleanError(msg)
    _refuse_repeated(periods=periods)
    return periods


def period_of(*, text: str, holder: str) -> str:
    """Read a period less the notes in square brackets after it, if any.

    The period is the text before the first bracket, each bracket after it
    opening a note that closes with nothing but a space after it before the
    next, so a bracket left open, or one before the period or within it, is
    refused rather than read into the period, as is text of notes alone.
    holder names what holds the text, for a refusal to name.
    """
    before, *notes = text.split(NOTE_OPENS)
    if NOTE_CLOSES in before or not all(_is_note(rest=note) for note in notes):
        msg = (
            f"{holder} has a period {text} whose square brackets are not notes"
            " after it, each closed, as 2015 [r] [note 5] has"
        )
        raise CleanError(msg)
    period = before.rstrip()
    if not period:
        msg = f"{holder} has a period {text} of notes alone, with no period before them"
        raise CleanError(msg)
    return period


def _is_note(*, rest: str) -> bool:
    # What follows a note's opening bracket: the note, its closing bracket,
    # then nothing but a space
    _, closes, after = rest.partition(NOTE_CLOSES)
    return bool(closes) and not after.strip()


def _refuse_repeated(*, periods: Mapping[str, str]) -> None:
    # Two header cells of one text 16.0's reader refuses, but two that differ
    # by their notes alone, as 2015 and 2015 [r], name one period, which
    # would have the values of both
    headers: dict[str, list[str]] = {}
    for header, period in periods.items():
        headers.setdefault(period, []).append(header)
    repeated = sorted(period for period, named in headers.items() if len(named) > 1)
    if repeated:
        each = "; ".join(
            f"{period} from {', '.join(headers[period])}" for period in repeated
        )
        msg = (
            "the table's header names more than one period once their notes are"
            f" left out: {each}"
        )
        raise CleanError(msg)


def _refuse_no_value(*, raw: pl.LazyFrame, headers: Sequence[str]) -> None:
    # Judged whole before it is turned long, as its rows are already in
    # memory, read so by 16.0's reader
    held = (
        raw.select(
            pl.any_horizontal(pl.col(name).is_not_null().any() for name in headers)
        )
        .collect()
        .item()
    )
    if not held:
        msg = "the table has no rows: every one of its period cells is empty"
        raise CleanError(msg)

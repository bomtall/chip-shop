from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.cast import BOOLEANS
from fryer.clean.error import CleanError
from fryer.core.frozen import FrozenModel
from fryer.core.part_years import (
    LAST_QUARTER,
    PART_YEAR,
    PART_YEAR_COLUMNS,
    QUARTER_NAMES,
    QUARTERS_COVERED,
    keeps_part_years,
)
from fryer.core.period_marks import MARK_COLUMNS, declared_marks
from fryer.core.sheet_layout import PERIOD, PERIOD_ADDED, VALUE

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from fryer.core.declaration import Table
    from fryer.core.period_marks import PeriodMark

# A period's header cell may give notes after the period, each in square
# brackets, as 2015 [r] [note 5], which come and go between releases as a
# figure is revised or a note renumbered, so the period is read without them;
# as is a cell of a column of periods that gives them, as Aug 2026 [r]. Where
# the table declares the column of a mark among them, as [r] or [p], it is
# kept there, for every figure of the period
NOTE_OPENS = "["
NOTE_CLOSES = "]"
# How the reader writes a flag, as clean_table casts one
WRITTEN = {flag: text for text, flag in BOOLEANS.items()}
# A period's header cell may give, between the period and any notes, one
# more thing in round brackets: the unit its figures are in, as
# 2016 (£ million), a footnote, as 2020(3), or a word, as 2025 (provisional),
# which a release may write or not, so the period is read without it too, as a
# cell of a column of periods is not, which no source writes so. Where the
# source says the unit its figures are in, a header that gives another fails,
# as its figures would mean something else; one that gives none is read in
# the unit the source says. Where the table keeps part years, what says which
# quarters of its year a period covers, as 2026 (Q1 - Q3 only), is kept for
# each of its figures, and nothing else may stand there
UNIT_OPENS = "("
UNIT_CLOSES = ")"
# What holds a period's header cell, for a refusal to name
HEADER_HOLDER = "the table's header"
# The wordings of a part year, as a refusal names them
_COVERED = ", ".join(QUARTERS_COVERED)
# The number of each row of the sheet's table while it is turned long. It
# starts with a space, which no header cell, read as one line less the spaces
# at its ends, can, so it clashes with none
_ROW = " row"


class HeaderPeriod(FrozenModel):
    # A period's header cell as the reader reads it: the period it names, and
    # the last quarter of its year it covers, where the header says it covers
    # part of its year only and the table keeps part years
    period: str
    last_quarter: int | None


def period_rows(*, table: Table, raw: pl.LazyFrame, unit: str | None) -> pl.LazyFrame:
    """Read a table of a column per period as a row for each id and period.

    The id columns are those the table declares, but its period and value,
    each found by any of its names, wherever it is in the header; every other
    header cell names a period, as its text reads less the notes in square
    brackets after it and what stands in round brackets before them, so a
    release that adds a period adds rows, and one that adds a note or a unit
    to a period reads it as before, and neither needs a change to the
    declaration; but where the source gives the unit its figures are in, unit,
    a period headed in another fails. A row of the result holds a row's id
    columns, the period, and the value in that period's cell, as text, for
    clean_table to cast and to make the markers the value declares null. A
    cell left empty is no value, so has no row, and a table with no value in
    any period's cell, which would have no row at all, fails, as a header with
    no rows does. An id column missing, or renamed, fails in clean_table, as
    any declared column missing does; its header cell is read as a period
    until then. The rows come in the order a person reads the sheet: row by
    row, and within a row its periods left to right. Where the table declares
    the column of a period's mark, marked_revised for [r] or
    marked_provisional for [p], a row holds it too, after the value, true
    where its period's header cell gives the mark among its notes, as July -
    September 2020 (Q2) [r] or 2024 [r] [p] does, so every figure of that
    period is marked, and false elsewhere, as text for clean_table to cast;
    figure_cells makes marked_revised true too where the value's own cell
    gives the mark. Every other note is left out, as in a table that declares
    neither. Where the table keeps part years, declaring part_year, a row
    holds it too, and last_quarter: true, and the last quarter the year
    covers, where its period's header says in round brackets which quarters
    of its year it covers, as 2026 (Q1 - Q3 only) does, and false and null
    elsewhere, as text for clean_table to cast. There, round brackets that
    say anything else, and a note that names a quarter, fail, so a part year
    reworded is not read as a whole one.
    """
    ids = id_headers(table=table)
    heading = raw.collect_schema().names()
    part_years = keeps_part_years(table=table)
    periods = _periods(heading=heading, ids=ids, unit=unit, part_years=part_years)
    _refuse_no_value(raw=raw, headers=list(periods))
    places = {header: place for place, header in enumerate(periods)}
    # Each read from the period's header cell, before it is named its period
    read = [
        pl.col(PERIOD).replace_strict(
            {header: each.period for header, each in periods.items()}
        ),
        *(
            marked_column(column=PERIOD, texts=periods, mark=mark)
            for mark in declared_marks(table=table)
        ),
        *(_part_year_columns(periods=periods) if part_years else ()),
    ]
    # Sorted, as polars leaves the order of an unpivot's rows unspecified:
    # its in-memory engine gives a period at a time, and its streaming
    # engine, the default, a morsel of rows at a time, so the order turns on
    # the threads. So a number of repeated keys, and the first cell a
    # refusal names, are each the sheet's own whatever the machine
    return (
        raw.with_row_index(name=_ROW)
        .unpivot(
            index=[_ROW, *(name for name in heading if name in ids)],
            on=list(periods),
            variable_name=PERIOD,
            value_name=VALUE,
        )
        .filter(pl.col(VALUE).is_not_null())
        .sort(_ROW, pl.col(PERIOD).replace_strict(places))
        .drop(_ROW)
        .with_columns(read)
    )


def id_headers(*, table: Table) -> frozenset[str]:
    """Each header cell an id column may be read from, by any of its names.

    Every column the table declares but the period and value the reader adds,
    the month and kind of a period of a second kind it adds beside them, the
    columns of a period's marks, and whether a period covers part of its year
    only and its last quarter, so a table of period columns reads every other
    header cell as a period.
    """
    return frozenset(
        each
        for name, names in table.read_names().items()
        if name not in PERIOD_ADDED
        and name not in MARK_COLUMNS
        and name not in PART_YEAR_COLUMNS
        for each in names
    )


def _periods(
    *,
    heading: Sequence[str],
    ids: frozenset[str],
    unit: str | None,
    part_years: bool,
) -> dict[str, HeaderPeriod]:
    # Each period's header cell, and the period it names
    headers = [name for name in heading if name not in ids]
    if not headers:
        msg = (
            "the table's header has no period column: each of its cells names an"
            " id column the table declares"
        )
        raise CleanError(msg)
    periods = {
        header: _header_period(text=header, unit=unit, part_years=part_years)
        for header in headers
    }
    # A table already long, with a column of each, is no table of periods
    clashing = [
        f"{each.period}, headed {header}"
        for header, each in periods.items()
        if each.period in PERIOD_ADDED
    ]
    if clashing:
        msg = (
            "the table's header has a period of a name the reader gives a column"
            f" it adds: {'; '.join(clashing)}"
        )
        raise CleanError(msg)
    _refuse_repeated(periods={header: each.period for header, each in periods.items()})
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


def marked(*, text: str, mark: PeriodMark) -> str:
    """Whether a period's text gives the mark among its notes, as a flag.

    As a period's header cell or a cell of a column of periods gives it, once
    period_of has read it: each square bracket in it opens a note of its own,
    closed before the next, so the mark is in it only as a note, the mark
    alone, among other notes, or with no space before it. Written as the
    reader writes a flag, for clean_table to cast.
    """
    return WRITTEN[mark.note in text]


def marked_column(*, column: str, texts: Iterable[str], mark: PeriodMark) -> pl.Expr:
    """Read the column a mark is kept in from a column of periods' texts.

    Whether each text of the column gives the mark, by marked, as a flag for
    every row that holds it: a period's header cell, in a table of period
    columns read long, or a cell of a column of periods, as the sheet gives
    it. texts are the column's texts, each already read by period_of.
    """
    flags = {text: marked(text=text, mark=mark) for text in texts}
    return (
        pl.col(column).replace_strict(flags, return_dtype=pl.String).alias(mark.column)
    )


def _part_year_columns(*, periods: Mapping[str, HeaderPeriod]) -> list[pl.Expr]:
    # Read from each period's header cell, as text for clean_table to cast:
    # whether it covers part of its year only, as the reader writes a flag,
    # and the last quarter it covers, null for a whole year
    header = pl.col(PERIOD)
    return [
        header.replace_strict(
            {
                text: WRITTEN[each.last_quarter is not None]
                for text, each in periods.items()
            },
            return_dtype=pl.String,
        ).alias(PART_YEAR),
        header.replace_strict(
            {
                text: None if each.last_quarter is None else str(each.last_quarter)
                for text, each in periods.items()
            },
            return_dtype=pl.String,
        ).alias(LAST_QUARTER),
    ]


def named_period(*, text: str) -> str:
    """Read the period a header cell names, as the reader of period columns does.

    Less the notes in square brackets after it and what stands in round
    brackets before them, its unit left unchecked, so a header the reader
    refuses is refused here too, with the same words.
    """
    return _header_period(text=text, unit=None, part_years=False).period


def _header_period(*, text: str, unit: str | None, part_years: bool) -> HeaderPeriod:
    # Less its notes, which come last, then what stands in round brackets
    # after the period: one pair, closed, at its end, so a bracket left open,
    # or one within the period, is refused rather than read into it. Where
    # the table keeps part years, the quarters its year covers are kept, and
    # nothing else may stand there, nor a note name a quarter
    period = period_of(text=text, holder=HEADER_HOLDER)
    if part_years:
        _refuse_quarter_notes(text=text)
    if UNIT_OPENS not in period and UNIT_CLOSES not in period:
        return HeaderPeriod(period=period, last_quarter=None)
    before, _, within = period.partition(UNIT_OPENS)
    given = within.removesuffix(UNIT_CLOSES).strip()
    paired = period.count(UNIT_OPENS) == 1 and period.count(UNIT_CLOSES) == 1
    if not (paired and period.endswith(UNIT_CLOSES) and given):
        msg = (
            f"{HEADER_HOLDER} has a period {text} whose round brackets are not one"
            " unit or footnote after it, closed, as 2016 (£ million) has"
        )
        raise CleanError(msg)
    if not before.strip():
        msg = (
            f"{HEADER_HOLDER} has a period {text} of a unit or footnote alone, with"
            " no period before it"
        )
        raise CleanError(msg)
    last = _last_quarter(text=text, given=given) if part_years else None
    if last is None and unit is not None and given != unit:
        msg = (
            f"{HEADER_HOLDER} has a period {text} in {given}, where the source"
            f" says its figures are in {unit}: a release in another unit, whose"
            " figures mean something else"
        )
        raise CleanError(msg)
    return HeaderPeriod(period=before.rstrip(), last_quarter=last)


def _last_quarter(*, text: str, given: str) -> int:
    # The last quarter a period's header says its year covers, by what stands
    # in its round brackets, given, in a table that keeps part years; what
    # says anything else fails, so a part year reworded is not read as a
    # whole one
    last = QUARTERS_COVERED.get(given)
    if last is None:
        msg = (
            f"{HEADER_HOLDER} has a period {text} whose round brackets say {given},"
            " where a table that keeps part years reads only the quarters its year"
            f" covers, as a part year's header says them, {_COVERED}: a part year"
            " reworded would be read as a whole one"
        )
        raise CleanError(msg)
    return last


def _refuse_quarter_notes(*, text: str) -> None:
    # A note in square brackets after the period, which is left out, that
    # names a quarter, in any case and however spaced, in a table that keeps
    # part years, as it may be a part year written as a note
    _, *notes = text.split(NOTE_OPENS)
    named = [
        note
        for note in (each.partition(NOTE_CLOSES)[0] for each in notes)
        if any(name in note.upper().replace(" ", "") for name in QUARTER_NAMES)
    ]
    if named:
        msg = (
            f"{HEADER_HOLDER} has a period {text} whose note names a quarter,"
            f" {NOTE_OPENS}{named[0]}{NOTE_CLOSES}, where a table that keeps part"
            " years reads the quarters its year covers in round brackets alone,"
            f" {_COVERED}: a part year written as a note would be read as a whole"
            " one"
        )
        raise CleanError(msg)


def _is_note(*, rest: str) -> bool:
    # What follows a note's opening bracket: the note, its closing bracket,
    # then nothing but a space
    _, closes, after = rest.partition(NOTE_CLOSES)
    return bool(closes) and not after.strip()


def _refuse_repeated(*, periods: Mapping[str, str]) -> None:
    # Two header cells of one text 16.0's reader refuses, but two that differ
    # by their notes or units alone, as 2015 and 2015 [r] or 2015 (£ million),
    # name one period, which would have the values of both
    refuse_read_alike(
        read=periods,
        why="the table's header names more than one period once their notes or"
        " units are left out",
    )


def refuse_read_alike(*, read: Mapping[str, str], why: str) -> None:
    """Refuse header cells that are read alike, so would share one key.

    read gives what each header cell is read as; why leads the refusal, which
    names each reading more than one cell gives, and the cells, in the order
    read gives them.
    """
    headers: dict[str, list[str]] = {}
    for header, reading in read.items():
        headers.setdefault(reading, []).append(header)
    alike = sorted(reading for reading, named in headers.items() if len(named) > 1)
    if alike:
        each = "; ".join(
            f"{reading} from {', '.join(headers[reading])}" for reading in alike
        )
        msg = f"{why}: {each}"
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

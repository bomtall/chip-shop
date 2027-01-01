from dataclasses import dataclass
from datetime import UTC, date, datetime
from enum import StrEnum, auto
from math import floor
from typing import TYPE_CHECKING, Protocol

import polars as pl

from fryer.ui.charts import MONTH_FORMAT, OTHER, Period
from fryer.ui.conditions import Condition, Operator
from fryer.ui.dashboard import NO_VALUE
from fryer.ui.relation import counted, fetched, quoted

if TYPE_CHECKING:
    from collections.abc import Mapping

    import duckdb

# Charts of a large asset, aggregated in the query, so only their bins leave
# DuckDB, however many rows they count; and the conditions a brush across
# one of them asks of the rows, so the other views can follow it

# The column each counts its rows in
ROWS = "rows"


class BinError(Exception):
    pass


class Written(Protocol):
    # How a band's ends are written, as fryer.ui.written writes a value

    def __call__(self, *, value: int) -> str: ...


@dataclass(frozen=True, kw_only=True)
class Bands:
    # Bands of a column width apart from bottom to top, each holding the
    # values above the one below up to and including its own top, as stamp
    # duty's thresholds do; the first also holds every value below it, and
    # the last every value above, so none is lost, and each is labelled so
    bottom: int
    top: int
    width: int
    written: Written

    def __post_init__(self) -> None:
        if self.width <= 0 or self.top <= self.bottom:
            msg = f"bands {self.width} wide cannot run from {self.bottom} to {self.top}"
            raise BinError(msg)
        if (self.top - self.bottom) % self.width:
            span = self.top - self.bottom
            msg = f"{span} is not a whole number of bands {self.width} wide"
            raise BinError(msg)

    @property
    def count(self) -> int:
        return (self.top - self.bottom) // self.width


class Span(StrEnum):
    MONTH = auto()
    YEAR = auto()


# How a chart over time names and writes each span, its start in start
PERIODS: Mapping[Span, Period] = {
    Span.MONTH: Period(column="start", title="Month", format=MONTH_FORMAT),
    Span.YEAR: Period(column="start", title="Year", format="%Y"),
}


def histogram(
    *, relation: duckdb.DuckDBPyRelation, column: str, bands: Bands
) -> pl.DataFrame:
    # band_bottom, band_top, band and rows of every band, one holding none
    # among them, as a gap in a histogram is a count of none
    count = bands.count
    placed = (
        f"least(greatest(ceil(({quoted(column=column)} - {bands.bottom})"
        f" / {bands.width}), 1), {count})::BIGINT"
    )
    answered = fetched(
        relation=relation.filter(f"{quoted(column=column)} IS NOT NULL").aggregate(
            f"{placed} AS band, count(*) AS {ROWS}", placed
        )
    )
    held = dict(answered.rows())
    bottoms = [bands.bottom + each * bands.width for each in range(count)]
    return pl.DataFrame(
        {
            "band_bottom": bottoms,
            "band_top": [bottom + bands.width for bottom in bottoms],
            "band": [
                _band_label(bands=bands, band=each) for each in range(1, count + 1)
            ],
            ROWS: [held.get(each, 0) for each in range(1, count + 1)],
        }
    )


def over_time(
    *, relation: duckdb.DuckDBPyRelation, column: str, span: Span
) -> pl.DataFrame:
    # start, the first day of each period holding a row, its end, the first
    # day of the next, and rows, in order
    start = f"date_trunc('{span}', {quoted(column=column)})::DATE"
    return fetched(
        relation=relation.filter(f"{quoted(column=column)} IS NOT NULL")
        .aggregate(
            f"{start} AS start, ({start} + INTERVAL 1 {span})::DATE AS end,"
            f" count(*) AS {ROWS}",
            start,
        )
        .order("start")
    )


# The names commonest gives bars of no one value
_NAMED = (OTHER, NO_VALUE)


def commonest(
    *, relation: duckdb.DuckDBPyRelation, column: str, shown: int
) -> pl.DataFrame:
    # category and rows of the commonest values, most first, a value no
    # row gives among them, and the rest as Other, so the bars add up to
    # every row while a column of a million values sends a handful. Ties
    # are broken by the value, so the same rows give the same bars. A value
    # written as the rest or a missing value is is counted in the rest, so
    # no two bars are named alike
    ranked = fetched(
        relation=relation.aggregate(
            f"{quoted(column=column)} AS category, count(*) AS {ROWS}"
        )
        .order(f"{ROWS} DESC, category ASC NULLS LAST")
        .limit(shown + len(_NAMED))
    )
    top = _named(
        frame=ranked.filter(
            pl.col("category")
            .cast(pl.String)
            .is_in(_NAMED)
            .not_()
            .fill_null(value=True)
        ).head(shown)
    )
    rest = counted(relation=relation) - top[ROWS].sum()
    if not rest:
        return top
    return pl.concat([top, pl.DataFrame({"category": [OTHER], ROWS: [rest]})])


def brushed_bands(
    *, selected: Mapping[str, object], column: str, bands: Bands
) -> tuple[Condition, ...]:
    # The bands a brush across a histogram touches, as Vega gives the brush,
    # by the bottom of the bands it spans; none when nothing is brushed. The
    # end bands, holding every value beyond them, add no bound there
    brushed = selected.get("band_bottom")
    if not isinstance(brushed, list) or len(brushed) != 2:  # noqa: PLR2004 - a brush's two ends
        return ()
    low, high = sorted(float(each) for each in brushed)
    first = max(floor((low - bands.bottom) / bands.width), 0)
    last = min(floor((high - bands.bottom) / bands.width), bands.count - 1)
    conditions = []
    if first > 0:
        conditions.append(
            Condition(
                column=column,
                operator=Operator.ABOVE,
                values=(bands.bottom + first * bands.width,),
            )
        )
    if last < bands.count - 1:
        conditions.append(
            Condition(
                column=column,
                operator=Operator.UP_TO,
                values=(bands.bottom + (last + 1) * bands.width,),
            )
        )
    return tuple(conditions)


def brushed_periods(
    *, selected: Mapping[str, object], column: str, span: Span
) -> tuple[Condition, ...]:
    # The periods a brush across a chart over time touches, as Vega gives
    # the brush, in milliseconds since 1970; none when nothing is brushed
    brushed = selected.get("start")
    if not isinstance(brushed, list) or len(brushed) != 2:  # noqa: PLR2004 - a brush's two ends
        return ()
    low, high = sorted(_day(milliseconds=float(each)) for each in brushed)
    return (
        Condition(
            column=column, operator=Operator.FROM, values=(_start(day=low, span=span),)
        ),
        Condition(
            column=column,
            operator=Operator.BELOW,
            values=(_next(start=_start(day=high, span=span), span=span),),
        ),
    )


def _band_label(*, bands: Bands, band: int) -> str:
    top = bands.bottom + band * bands.width
    if band == 1:
        return f"Up to {bands.written(value=top)}"
    if band == bands.count:
        return f"Over {bands.written(value=top - bands.width)}"
    return (
        f"Over {bands.written(value=top - bands.width)},"
        f" up to {bands.written(value=top)}"
    )


def _named(*, frame: pl.DataFrame) -> pl.DataFrame:
    # A value no row gives is named as a table writes one
    return frame.with_columns(
        pl.col("category").cast(pl.String).fill_null(NO_VALUE)
    ).select("category", ROWS)


_SPAN_MONTHS: Mapping[Span, int] = {Span.MONTH: 1, Span.YEAR: 12}


def _start(*, day: date, span: Span) -> date:
    return day.replace(month=1 if span == Span.YEAR else day.month, day=1)


def _next(*, start: date, span: Span) -> date:
    months = start.year * 12 + start.month - 1 + _SPAN_MONTHS[span]
    return date(months // 12, months % 12 + 1, 1)


def _day(*, milliseconds: float) -> date:
    return datetime.fromtimestamp(milliseconds / 1000, tz=UTC).date()

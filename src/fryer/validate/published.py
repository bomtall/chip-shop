from abc import abstractmethod
from typing import TYPE_CHECKING, Annotated, override

import polars as pl
from pydantic import AfterValidator, BeforeValidator, Field

from fryer.core.declaration import Identifier, Key
from fryer.core.frozen import FrozenModel
from fryer.validate.drift import Change, MaxChange, change_text, within_change
from fryer.validate.validator import (
    Check,
    Subject,
    Validator,
    ValidatorName,
    measured_text,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

# A figure an official source published, such as the ONS's median price for a
# year, set against the same figure worked out from one key of an aggregate,
# so a key that no longer counts what the source counts is held. Each check
# says where the figure is published and quotes the source, so the console can
# show the comparison as the declaration states it


class Condition(FrozenModel):
    # A value a column must hold, written column=value in a declaration,
    # whose parameters are text
    column: Identifier
    value: str


def _written(text: object) -> object:
    if not isinstance(text, str):
        return text
    column, equals, value = text.partition("=")
    if not equals:
        msg = f"a condition is written column=value, not {text!r}"
        raise ValueError(msg)
    return {"column": column, "value": value}


# The rows whose every column named holds one of the values given for it: a
# column named twice may hold either value, as houses are of three property
# types, and every column named must match
Conditions = tuple[Annotated[Condition, BeforeValidator(_written)], ...]


def matching(*, conditions: Conditions) -> pl.Expr:
    # Compared as text, as the declaration writes them, so a month is
    # written as its first day, 2024-03-01
    return pl.all_horizontal(
        pl.lit(value=True),
        *(
            pl.col(column).cast(pl.String).is_in(each)
            for column, each in by_column(conditions=conditions).items()
        ),
    )


def by_column(*, conditions: Conditions) -> dict[str, list[str]]:
    # The values given for each column named, in the order the conditions
    # first name it: a row matches any value of a column and every column
    values: dict[str, list[str]] = {}
    for condition in conditions:
        values.setdefault(condition.column, []).append(condition.value)
    return values


def _https(url: str) -> str:
    if not url.startswith("https://"):
        msg = f"a published figure is cited by an https address, not {url!r}"
        raise ValueError(msg)
    return url


class PublishedFigure(Validator):
    """Judge a figure of one key's rows against the figure a source published.

    Every key is judged, as every validator judges each key, but only the key
    the figure is of is measured; any other passes, measuring nothing.
    """

    key: Key
    # What the figure is, as a person reads it, with the table and the cell
    # it is in where the quote names only the table
    label: str = Field(min_length=1)
    column: Identifier
    where: Conditions
    published: float
    max_change: MaxChange
    change: Change
    source: Annotated[str, AfterValidator(_https)]
    # The source's own words, as written, stating the figure or naming the
    # table it is in
    quote: str = Field(min_length=1)

    @abstractmethod
    def _columns(self) -> frozenset[str]:
        """Name the number columns the figure reads besides those of where."""

    def conditions(self) -> Conditions:
        # Every condition the figure's rows are matched by: where's, and a
        # share's part
        return self.where

    def read_columns(self) -> frozenset[str]:
        # Every column the figure reads, those of its conditions too
        named = {condition.column for condition in self.conditions()}
        return frozenset(named) | self._columns()

    @abstractmethod
    def _figure(self, *, rows: pl.LazyFrame) -> float | None:
        """Work out the figure from the rows where matches, None of none."""

    @override
    def check(self, *, subject: Subject) -> Check:
        if subject.key != self.key:
            return Check(
                validator=self.name,
                column_name=self.column,
                passed=True,
                measured=None,
                expected=f"{self.label}, judged in key {self.key} alone",
            )
        figure = self.figure(data=subject.data)
        return Check(
            validator=self.name,
            column_name=self.column,
            passed=figure is not None
            and within_change(
                value=figure,
                centre=self.published,
                change=self.change,
                max_change=self.max_change,
            ),
            measured=None if figure is None else measured_text(value=figure),
            expected=self.expected(),
        )

    def figure(self, *, data: pl.LazyFrame) -> float | None:
        # None when a column is missing, or one counted is not a number, which
        # is a config fix
        schema = data.collect_schema()
        if not self.read_columns() <= set(schema.names()) or not all(
            schema[column].is_numeric() for column in self._columns()
        ):
            return None
        return self._figure(rows=data.filter(matching(conditions=self.where)))

    def expected(self) -> str:
        # The rule of the key the figure is of, which the console finds its
        # check by, its tolerance worded as every change allowed is
        changed = change_text(
            centre=self.published, change=self.change, max_change=self.max_change
        )
        return f"{self.label}: {changed}, as published at {self.source}"


class PublishedTotal(PublishedFigure):
    # The total of a column, such as the sales or the collisions counted in a
    # year; of no rows, nothing, as a key holding none of what is counted
    # measured no total of it
    name = ValidatorName.PUBLISHED_TOTAL

    @override
    def _columns(self) -> frozenset[str]:
        return frozenset({self.column})

    @override
    def _figure(self, *, rows: pl.LazyFrame) -> float | None:
        counted, total = (
            rows.select(pl.len(), pl.col(self.column).sum())
            .collect(engine="streaming")
            .row(0)
        )
        return float(total) if counted else None


class PublishedShare(PublishedFigure):
    # The share of a column's total held by the rows that also match part,
    # such as the share of new houses sold leasehold
    name = ValidatorName.PUBLISHED_SHARE

    part: Annotated[Conditions, Field(min_length=1)]

    @override
    def _columns(self) -> frozenset[str]:
        return frozenset({self.column})

    @override
    def conditions(self) -> Conditions:
        return (*self.where, *self.part)

    @override
    def _figure(self, *, rows: pl.LazyFrame) -> float | None:
        counted = pl.col(self.column)
        whole, part = (
            rows.select(
                counted.sum(),
                counted.filter(matching(conditions=self.part)).sum().alias("part"),
            )
            .collect(engine="streaming")
            .row(0)
        )
        return None if not whole else part / whole


class PublishedMedian(PublishedFigure):
    # The value of a column at the middle of the rows, each counted as many
    # times as its weight says, such as the top of the price band holding the
    # middle sale; the lower of the two middle ones of an even count
    name = ValidatorName.PUBLISHED_MEDIAN

    weight: Identifier

    @override
    def _columns(self) -> frozenset[str]:
        return frozenset({self.column, self.weight})

    @override
    def _figure(self, *, rows: pl.LazyFrame) -> float | None:
        median = (
            lower_medians(rows=rows, value=self.column, weight=self.weight, by=())
            .collect(engine="streaming")
            .item()
        )
        return None if median is None else float(median)


def lower_medians(
    *, rows: pl.LazyFrame, value: str, weight: str, by: Sequence[str]
) -> pl.LazyFrame:
    """Give the lower median of value in each group of by, as PublishedMedian does.

    Each row counts as many times as its weight, so the medians of price bands
    and their counts are those of the sales they count, as the console shows
    them beside the published ones.
    """
    summed = rows.group_by(*by, value).agg(pl.col(weight).sum()).drop_nulls(value)
    running = pl.col(weight).cum_sum()
    total = pl.col(weight).sum()
    if by:
        running, total = running.over(by, order_by=value), total.over(by)
    else:
        running = running.over(order_by=value)
    # Doubled, so an odd total needs no half
    return (
        summed.filter((total > 0) & (running * 2 >= total))
        .group_by(*by)
        .agg(pl.col(value).min())
    )


class PublishedMean(PublishedFigure):
    # The mean of a column with each row counted as many times as its weight
    # says, such as the average Attainment 8 score of every pupil, from each
    # school's average and its pupils; a row without either counts for
    # nothing, and of no weight, nothing
    name = ValidatorName.PUBLISHED_MEAN

    weight: Identifier

    @override
    def _columns(self) -> frozenset[str]:
        return frozenset({self.column, self.weight})

    @override
    def _figure(self, *, rows: pl.LazyFrame) -> float | None:
        value, weight = pl.col(self.column), pl.col(self.weight)
        weighted, weights = (
            rows.drop_nulls([self.column, self.weight])
            .select((value * weight).sum(), weight.sum().alias("weights"))
            .collect(engine="streaming")
            .row(0)
        )
        return None if not weights else weighted / weights


class PublishedValue(PublishedFigure):
    # The value of a column in the one row where matches, such as a month's
    # rate of a series or the world's life expectancy in a year; nothing of no
    # rows, of more than one, which a figure of one place and time cannot be,
    # or of a row without a value
    name = ValidatorName.PUBLISHED_VALUE

    @override
    def _columns(self) -> frozenset[str]:
        return frozenset({self.column})

    @override
    def _figure(self, *, rows: pl.LazyFrame) -> float | None:
        values = rows.select(self.column).collect(engine="streaming")[self.column]
        if values.len() != 1 or values[0] is None:
            return None
        return float(values[0])

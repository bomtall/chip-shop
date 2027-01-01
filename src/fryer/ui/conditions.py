from dataclasses import dataclass
from datetime import date, datetime
from enum import StrEnum, auto
from functools import reduce
from operator import eq, ge, gt, le, lt
from typing import TYPE_CHECKING, Protocol

import duckdb

from fryer.core.declaration import DType

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Mapping, Sequence

    from fryer.core.declaration import Column

# A filter on a large asset, kept in the page's address so any view can be
# bookmarked or sent: each condition is a parameter named for its column and
# operator, as price.from=100000, a column of several values given it once
# for each, and the rows kept are those every condition holds of. Each is
# applied as DuckDB's own expressions, so a value is never read as SQL


class Operator(StrEnum):
    EQUALS = auto()
    IN = auto()
    # Text holding the value, in any case, as a person searching types it
    CONTAINS = auto()
    FROM = auto()
    ABOVE = auto()
    UP_TO = auto()
    BELOW = auto()


# Written between a column and its operator in a parameter's name. No
# declared column holds one, as each is an identifier
SEPARATOR = "."

Value = str | int | float | bool | date | datetime

_ORDERED = frozenset({Operator.FROM, Operator.ABOVE, Operator.UP_TO, Operator.BELOW})
_MATCHED = frozenset({Operator.EQUALS, Operator.IN})
# What each dtype can be asked: a float only a range, as one sum computed
# twice can differ in its last digits, and a shape nothing
_OPERATORS: Mapping[DType, frozenset[Operator]] = {
    DType.STR: _MATCHED | {Operator.CONTAINS},
    DType.I64: _MATCHED | _ORDERED,
    DType.F64: _ORDERED,
    DType.BOOL: frozenset({Operator.EQUALS}),
    DType.DATE: _MATCHED | _ORDERED,
    DType.DATETIME: _ORDERED,
    DType.GEOMETRY: frozenset(),
}
_COMPARED: Mapping[
    Operator, Callable[[duckdb.Expression, duckdb.Expression], duckdb.Expression]
] = {
    Operator.EQUALS: eq,
    Operator.FROM: ge,
    Operator.ABOVE: gt,
    Operator.UP_TO: le,
    Operator.BELOW: lt,
}
_TRUTHS = {"true": True, "false": False}


def _truth(text: str) -> bool:
    if text not in _TRUTHS:
        raise ValueError(text)
    return _TRUTHS[text]


# What a declared I64 holds. Python's int holds any whole number, which
# DuckDB cannot take as a constant, so one outside it is no value of the column
_I64 = range(-(2**63), 2**63)


def _whole(text: str) -> int:
    value = int(text)
    if value not in _I64:
        raise ValueError(text)
    return value


_PARSED: Mapping[DType, Callable[[str], Value]] = {
    DType.STR: str,
    DType.I64: _whole,
    DType.F64: float,
    DType.BOOL: _truth,
    DType.DATE: date.fromisoformat,
    DType.DATETIME: datetime.fromisoformat,
}


class ConditionError(Exception):
    pass


@dataclass(frozen=True, kw_only=True)
class Condition:
    column: str
    operator: Operator
    # One value, or for IN every value a row may hold
    values: tuple[Value, ...]


class Params(Protocol):
    # The page's address's query, as mo.query_params gives it

    def __iter__(self) -> Iterator[str]: ...

    def get_all(self, key: str, /) -> list[str]: ...


def conditions_of(
    *, params: Params, columns: Mapping[str, Column]
) -> tuple[Condition, ...]:
    # Every parameter named for a column and an operator, in the address's
    # order; any other, as the page's own file, is not a condition. One that
    # names no column, asks a column what its dtype cannot be asked, or
    # gives a value it cannot hold is refused, never dropped, as rows
    # unfiltered would read as filtered
    found = []
    for name in params:
        column, separator, asked = name.rpartition(SEPARATOR)
        if not separator or asked not in set(Operator):
            continue
        found.append(
            _condition(
                column=column,
                operator=Operator(asked),
                texts=params.get_all(name),
                columns=columns,
            )
        )
    return tuple(found)


def param_of(*, condition: Condition) -> tuple[str, list[str]]:
    # A condition as the address keeps it, read back by conditions_of
    return (
        param_name(column=condition.column, operator=condition.operator),
        [_written(value=value) for value in condition.values],
    )


def param_name(*, column: str, operator: Operator) -> str:
    return f"{column}{SEPARATOR}{operator}"


def filtered(
    *, relation: duckdb.DuckDBPyRelation, conditions: Sequence[Condition]
) -> duckdb.DuckDBPyRelation:
    if not conditions:
        return relation
    held = reduce(
        lambda left, right: left & right,
        [_expression(condition=each) for each in conditions],
    )
    return relation.filter(held)


def _condition(
    *,
    column: str,
    operator: Operator,
    texts: Sequence[str],
    columns: Mapping[str, Column],
) -> Condition:
    declared = columns.get(column)
    if declared is None:
        msg = f"a filter names {column!r}, which is no column of the asset"
        raise ConditionError(msg)
    if operator not in _OPERATORS[declared.dtype]:
        msg = (
            f"{column} holds {declared.dtype} values, which cannot be asked {operator}"
        )
        raise ConditionError(msg)
    if operator != Operator.IN and len(texts) != 1:
        msg = f"{column}{SEPARATOR}{operator} takes one value, not {len(texts)}"
        raise ConditionError(msg)
    parse = _PARSED[declared.dtype]
    try:
        values = tuple(parse(text) for text in texts)
    except ValueError as error:
        msg = f"{column} holds {declared.dtype} values, and {texts!r} is not one"
        raise ConditionError(msg) from error
    return Condition(column=column, operator=operator, values=values)


def _expression(*, condition: Condition) -> duckdb.Expression:
    column = duckdb.ColumnExpression(condition.column)
    constants = [duckdb.ConstantExpression(value) for value in condition.values]
    if condition.operator == Operator.IN:
        return column.isin(*constants)
    if condition.operator == Operator.CONTAINS:
        return duckdb.FunctionExpression(
            "contains",
            duckdb.FunctionExpression("lower", column),
            duckdb.FunctionExpression("lower", constants[0]),
        )
    return _COMPARED[condition.operator](column, constants[0])


def _written(*, value: Value) -> str:
    # bool before int, as a bool is one
    match value:
        case bool():
            return str(value).lower()
        case date() | datetime():
            return value.isoformat()
        case _:
            return str(value)

from enum import StrEnum, auto
from typing import TYPE_CHECKING

from fryer.core.declaration import TIME_DTYPES, DType

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import Column, Table

# The words a table's declaration uses only to attach validators. Kept out of
# fryer.core.declaration, which every build reaches, so a new kind or suite
# changes the code hash of no build, and checked as a declaration loads

NUMBER_DTYPES = frozenset({DType.I64, DType.F64})


class ColumnKind(StrEnum):
    IDENTIFIER = auto()
    MONEY_GBP = auto()
    EVENT_DATE = auto()
    POSTCODE = auto()
    LSOA_CODE = auto()
    # An LSOA code, or a Scottish data zone where a postcode places a row there
    LSOA_OR_DATA_ZONE = auto()
    # Any GSS code, of any area of the UK, the Channel Islands or the Isle of Man
    GSS_CODE = auto()
    LATITUDE = auto()
    LONGITUDE = auto()
    # Metres east and north of the British National Grid's origin
    EASTING = auto()
    NORTHING = auto()
    # A share of a whole, from 0 to 1, as a share of pupils or a percentile
    SHARE = auto()


# The kinds whose column is never null, as fryer.validate.kinds attaches
# not_null to them, so none can be absent from some keys, as null there
NEVER_NULL_KINDS = frozenset({ColumnKind.MONEY_GBP, ColumnKind.EVENT_DATE})

# The dtypes each kind can hold. An identifier is an integer, as the profiler
# keeps its extremes exact only for one
KIND_DTYPES: Mapping[ColumnKind, frozenset[DType]] = {
    ColumnKind.IDENTIFIER: frozenset({DType.I64}),
    ColumnKind.MONEY_GBP: NUMBER_DTYPES,
    ColumnKind.EVENT_DATE: TIME_DTYPES,
    ColumnKind.POSTCODE: frozenset({DType.STR}),
    ColumnKind.LSOA_CODE: frozenset({DType.STR}),
    ColumnKind.LSOA_OR_DATA_ZONE: frozenset({DType.STR}),
    ColumnKind.GSS_CODE: frozenset({DType.STR}),
    ColumnKind.LATITUDE: frozenset({DType.F64}),
    ColumnKind.LONGITUDE: frozenset({DType.F64}),
    ColumnKind.EASTING: NUMBER_DTYPES,
    ColumnKind.NORTHING: NUMBER_DTYPES,
    ColumnKind.SHARE: frozenset({DType.F64}),
}


class BoundStatistic(StrEnum):
    # The statistics of a number column that bounds can be declared for; each
    # is the name of the validator that judges it
    MEAN = auto()
    STANDARD_DEVIATION = auto()
    SKEW = auto()
    KURTOSIS = auto()
    MINIMUM = auto()
    MAXIMUM = auto()
    MEDIAN = auto()


class Suite(StrEnum):
    # A series has no period missing between the first and last date of each
    # of its event_date columns. A table is one series, so it names one at most
    DAILY_SERIES = auto()
    MONTHLY_SERIES = auto()
    YEARLY_SERIES = auto()


def of_kind(*, table: Table, kind: ColumnKind) -> tuple[str, ...]:
    # The names of the columns of one kind, in column order
    return tuple(name for name, column in table.columns.items() if column.kind == kind)


def vocabulary_problems(*, table: Table) -> list[str]:
    # Each as where it is, then what is wrong, as a refused field is described
    problems = [
        f"table.columns.{name}.{problem}"
        for name, column in table.columns.items()
        for problem in _column_problems(column=column)
    ]
    problems += [f"table.suites: {problem}" for problem in _suite_problems(table=table)]
    return problems


def _column_problems(*, column: Column) -> list[str]:
    problems = (
        []
        if column.kind is None
        else _kind_problems(
            kind=column.kind, dtype=column.dtype, ranged=column.ranged()
        )
    )
    problems += [
        f"bounds: {statistic} is not a statistic: {_listed(words=BoundStatistic)}"
        for statistic in column.bounds
        if statistic not in BoundStatistic
    ]
    # An identifier has no moments or sketch to bound
    number = column.dtype in NUMBER_DTYPES and column.kind != ColumnKind.IDENTIFIER
    if column.bounds and not number:
        problems.append(
            "bounds: bounds judge the statistics of a number that is not an identifier"
        )
    return problems


def _kind_problems(*, kind: str, dtype: DType, ranged: bool) -> list[str]:
    if kind not in ColumnKind:
        return [f"kind: {kind} is not a kind: {_listed(words=ColumnKind)}"]
    held = KIND_DTYPES[ColumnKind(kind)]
    if ranged and kind in NEVER_NULL_KINDS:
        problem = (
            f"kind: a column of kind {kind} is never null, so it cannot be absent"
            " from some keys, as first_key, last_key or absent_from says it is"
        )
        return [problem]
    if dtype in held:
        return []
    return [f"kind: a {kind} column holds {' or '.join(sorted(held))}, not {dtype}"]


def _suite_problems(*, table: Table) -> list[str]:
    problems = [
        f"{suite} is not a suite: {_listed(words=Suite)}"
        for suite in table.suites
        if suite not in Suite
    ]
    if len(table.suites) > 1:
        problems.append(
            "a table is one series, so it names one suite at most,"
            f" not {len(table.suites)}"
        )
    if table.suites and not of_kind(table=table, kind=ColumnKind.EVENT_DATE):
        problems.append(
            f"{', '.join(table.suites)} judge the event_date columns, and the table"
            " has none"
        )
    return problems


def _listed(*, words: type[StrEnum]) -> str:
    return ", ".join(words)

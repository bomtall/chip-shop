from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.refuse import refuse_rows
from fryer.clean.repeats import number_repeats
from fryer.clean.zipped import scan_member, zipped_rows

if TYPE_CHECKING:
    from fryer.clean.raw_key import RawKey
    from fryer.core.declaration import Table

# The frequency and the period, by their SDMX ids in lower case, as a BIS
# column is named. A group row gives neither, as a group holds every series
# that shares its other dimensions, of whatever frequency, for every period
SPANNED = ("freq", "time_period")
# The value and its status, which SDMX attaches to an observation alone, so no
# group row gives either. A value written NaN is read as null, but its status
# still says why it is missing
OBSERVED = ("obs_value", "obs_status")
# Names no declared column can have, since a column's name holds no colon: a
# mark on each group, and the end of each column a group gives
FOUND = "group:found"
GIVEN = ":group"
NO_GROUP = "an observation has no group row to give it its series' attributes"
UNSPANNED = "an observation gives neither its frequency nor its period"
TWO_ROWS = (
    "a group of series has two rows that differ, so its observations could take"
    " either's attributes"
)


def build_sdmx_grouped(*, table: Table, raw: RawKey) -> pl.LazyFrame:
    # The build of a zip of SDMX-CSV that writes a row for each group of
    # series as well as one for each observation, the group's holding the
    # attributes, such as the unit, that its observations leave empty. The
    # members are read and cleaned as any zip's are, then each group's
    # attributes are carried onto its observations and the group rows
    # dropped, so the table has a row per observation, numbered where its
    # source repeats keys once no group row is among them. One module, so the
    # code hash follows the carrying as well as the reader and the cleaning
    return number_repeats(
        table=table,
        rows=carried(
            frame=zipped_rows(table=table, raw=raw, reader=scan_member), table=table
        ),
    )


def carried(*, frame: pl.LazyFrame, table: Table) -> pl.LazyFrame:
    by = [name for name in table.primary_key if name not in SPANNED]
    # A row that gives a frequency or a period is an observation, so one
    # missing its period is not taken for a group, and fails the primary key
    grouped = pl.all_horizontal(pl.col(name).is_null() for name in SPANNED)
    # In the observations' order, which polars otherwise leaves to its threads
    # once the frame is read back from Parquet, as the zip's build gives it
    joined = frame.filter(grouped.not_()).join(
        _groups(rows=frame.filter(grouped), by=by),
        on=by,
        how="left",
        suffix=GIVEN,
        maintain_order="left",
    )
    return joined.select(
        _keyed(name=name) if name in by else _given(name=name) for name in table.columns
    )


def _groups(*, rows: pl.LazyFrame, by: list[str]) -> pl.LazyFrame:
    # Each group once, marked found. A row with a value or a status is an
    # observation missing its frequency and period, refused before anything
    # else, so it is never taken for its group's row, nor dropped as one
    observed = pl.any_horizontal(pl.col(name).is_not_null() for name in OBSERVED)
    found = refuse_rows(
        where=observed, reason=pl.lit(UNSPANNED), value=pl.lit(value=True)
    )
    # Some data sets write a group's row once for each series in it, so a row
    # repeated whole is one group; two rows of one group that differ are
    # refused, as an observation could take either's attributes
    twice = refuse_rows(
        where=pl.len().over(by) > 1, reason=pl.lit(TWO_ROWS), value=pl.col(FOUND)
    )
    return (
        rows.with_columns(found.alias(FOUND)).unique().with_columns(twice.alias(FOUND))
    )


def _keyed(*, name: str) -> pl.Expr:
    # A series with no group row would have none of its attributes, which a
    # null could not be told from, so it fails the build
    return refuse_rows(
        where=pl.col(FOUND).is_null(), reason=pl.lit(NO_GROUP), value=pl.col(name)
    ).alias(name)


def _given(*, name: str) -> pl.Expr:
    # The observation's own value, else its group's; where both give one, they
    # must agree, or one would be dropped unseen
    own, group = pl.col(name), pl.col(f"{name}{GIVEN}")
    return refuse_rows(
        where=own != group,
        reason=pl.lit(f"an observation and its group row give {name} two values"),
        value=pl.coalesce(own, group),
    ).alias(name)

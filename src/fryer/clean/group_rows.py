from itertools import pairwise
from typing import TYPE_CHECKING

import polars as pl

from fryer.clean.error import CleanError
from fryer.clean.figures import headers_of
from fryer.core.sheet_layout import GROUP_MEMBERS, GROUP_NAME, GROUP_ROWS, parted

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fryer.core.declaration import Table
    from fryer.core.sheet_layout import GroupRows

# The cells of the columns that tell and name the group rows, as they are
# judged. Each starts with a space, which no header cell, read as one line
# less the spaces at its ends, can, so neither clashes with one
_TOLD = " told"
_NAMED = " named"


def group_rows(*, table: Table, raw: pl.LazyFrame, groups: GroupRows) -> pl.LazyFrame:
    """Read each row of a sheet with the group the row at or above it leads.

    As a sheet whose rows come in groups, each led by a row of its own that
    names its group, as a table of people by age repeats its age bands under
    each group of people it counts, so no row's label is a key until it is
    read with its group. A group row is one whose cell of the column the
    source names gives one of the labels it names; each row is read with the
    name of the group row at or above it, that row's cell of the column the
    source says names its group, in a column the reader adds, and a group
    row is kept, as a row of its own group, as it carries figures of its own,
    which need not be the sum of its group's.

    The layout is judged before any row is read with a group, so one that
    does not match fails the build: each label names a group row, so one
    declared wrong, or a group row a release drops or renames, fails; the
    first row is a group row, so no row is of no group; the group rows come
    in the order of their labels, so one a release moves fails; and each
    gives its group a name. Where the source names the labels of the rows
    each group row leads, each row that leads none gives one its group
    holds, so a row a release moves to another group, or adds, fails rather
    than being read with that group unseen; where it does not, a group row a
    release adds, of a label the source does not name, is read as a row of
    the group above it, for the map of the column that tells the group rows
    to refuse. The sheet's own rows are judged, before any is passed over or
    read as a row for each period, and keep their order.
    """
    present = raw.collect_schema().names()
    # A header cell of the name the reader gives the column it adds would be
    # read into it, then replaced
    if GROUP_NAME in present:
        msg = (
            f"the table's header has a column {GROUP_NAME}, the name of the"
            f" column params.{GROUP_ROWS} adds"
        )
        raise CleanError(msg)
    told = headers_of(table=table, names=[groups.column], present=present)
    named = headers_of(table=table, names=[groups.named_by], present=present)
    # A column the header lacks, which clean_table refuses, as it does any
    # declared column missing, so the rows are left for it
    if not (told and named):
        return raw
    telling, naming = pl.coalesce(told), pl.coalesce(named)
    cells = raw.select(telling.alias(_TOLD), naming.alias(_NAMED)).collect()
    _refuse_unmatched(
        groups=groups, told=cells[_TOLD].to_list(), named=cells[_NAMED].to_list()
    )
    # An empty cell gives no label, so leads no group
    leads = telling.is_in(groups.labels).fill_null(value=False)
    return raw.with_columns(
        pl.when(leads).then(naming).forward_fill().alias(GROUP_NAME)
    )


def _refuse_unmatched(
    *, groups: GroupRows, told: Sequence[str | None], named: Sequence[str | None]
) -> None:
    # Each cell of the rows in the sheet's order, of the column that tells
    # the group rows and of the one that names their groups
    missing = [label for label in groups.labels if label not in told]
    if missing:
        msg = (
            f"params.{GROUP_ROWS} names {parted(texts=missing)}, which no row of"
            f" the table gives in {groups.column}: a group row declared wrong, or"
            " one a release dropped or renamed"
        )
        raise CleanError(msg)
    if told[0] not in groups.labels:
        msg = (
            f"the table's first row gives {told[0] or 'nothing'} in {groups.column},"
            f" which is none of the group rows params.{GROUP_ROWS} names, so it is"
            " of no group: a row a release added above the first group row"
        )
        raise CleanError(msg)
    _refuse_out_of_order(groups=groups, told=told)
    _refuse_misplaced(groups=groups, told=told)
    unnamed = [
        label
        for label, name in zip(told, named, strict=True)
        if label in groups.labels and name is None
    ]
    if unnamed:
        msg = (
            f"the group row that gives {unnamed[0]} in {groups.column} gives"
            f" nothing in {groups.named_by}, which names its group, so its rows"
            " would be read with no group"
        )
        raise CleanError(msg)


def _refuse_misplaced(*, groups: GroupRows, told: Sequence[str | None]) -> None:
    # Each row that leads no group gives a label of the rows the group row
    # above it leads, where the source names them; the first row leads a
    # group, as is judged before
    if groups.members is None:
        return
    group = ""
    for label in told:
        if label is not None and label in groups.labels:
            group = label
        elif label not in groups.members.get(group, ()):
            msg = (
                f"the row that gives {label or 'nothing'} in {groups.column} is"
                f" read with the group row {group}, whose rows params.{GROUP_MEMBERS}"
                " gives no such label: a row a release moved to another group, or"
                " added"
            )
            raise CleanError(msg)


def _refuse_out_of_order(*, groups: GroupRows, told: Sequence[str | None]) -> None:
    # A label again right after itself is in order, as where one kind of row
    # leads each group
    places = {label: place for place, label in enumerate(groups.labels)}
    leading = [label for label in told if label in places]
    for before, label in pairwise(leading):
        if places[label] < places[before]:
            msg = (
                f"the table's group rows give {label} after {before}, where"
                f" params.{GROUP_ROWS} gives them in the order"
                f" {parted(texts=groups.labels)}: a group row a release moved, or"
                " added out of place"
            )
            raise CleanError(msg)

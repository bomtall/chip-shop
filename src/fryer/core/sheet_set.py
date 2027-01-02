from typing import TYPE_CHECKING, Annotated

from pydantic import Field

from fryer.core.frozen import FrozenModel
from fryer.core.sheet_layout import (
    SHEET,
    LayoutError,
    labels_of,
    layout_of,
    layout_on,
    parted,
    text_of,
)

if TYPE_CHECKING:
    from fryer.core.declaration import Source
    from fryer.core.sheet_layout import SheetLayout

# The params of a table read across several sheets of its workbook, each laid
# out alike, as Defra's family food datasets give a sheet a region, each laid
# out as the UK's sheet is, so the sheets are one table keyed by which sheet a
# row is on: the names of the sheets, each as the workbook writes it, in the
# order they are read, each parted from the next by a semicolon, given in
# place of params.sheet, two at least, as one is params.sheet's to name; the
# name of the column the reader adds, holding each row's sheet's name as the
# workbook writes it, which the table declares and keys by, as rows of two
# sheets may share every other key; and the names of the workbook's other
# sheets, as its cover and notes, each passed over, none where not given. The
# workbook holds these sheets and no other, so a sheet a release adds, drops
# or renames fails the build rather than being read, or left unread, unseen.
# A count of rows a source gives, as params.keyless_rows, counts every
# sheet's
SHEETS = "sheets"
SHEETS_KEYED_BY = "sheets_keyed_by"
SHEETS_PASSED_OVER = "sheets_passed_over"
# The fewest sheets a table is read across, as one is params.sheet's to name
FEWEST_SHEETS = 2


class SheetSet(FrozenModel):
    # The sheets of a workbook a table is read across, in the order they are
    # read; the column the reader adds that names each row's sheet; and the
    # workbook's other sheets, each passed over
    read: tuple[Annotated[str, Field(min_length=1)], ...] = Field(
        min_length=FEWEST_SHEETS
    )
    keyed_by: str = Field(min_length=1)
    passed_over: tuple[Annotated[str, Field(min_length=1)], ...]


def sheet_set_of(*, source: Source) -> SheetSet | None:
    # None when none is given, so a table is read from the one sheet
    # params.sheet names, as before
    read = labels_of(
        source=source,
        name=SHEETS,
        says="the names of the sheets the table is read across",
    )
    keyed_by = text_of(
        source=source,
        name=SHEETS_KEYED_BY,
        says="the name of the column the reader adds, holding each row's sheet's name",
    )
    passed_over = labels_of(
        source=source,
        name=SHEETS_PASSED_OVER,
        says="the names of the workbook's other sheets",
    )
    if read is None:
        if keyed_by is not None or passed_over is not None:
            msg = (
                f"params.{SHEETS_KEYED_BY} and params.{SHEETS_PASSED_OVER} say how"
                " a table is read across a workbook's sheets, so are given only"
                f" with params.{SHEETS}"
            )
            raise LayoutError(msg)
        return None
    if SHEET in source.params:
        msg = (
            f"params.{SHEETS} names the sheets the table is read across, in place"
            f" of params.{SHEET}, so a source gives one or the other"
        )
        raise LayoutError(msg)
    if keyed_by is None:
        msg = (
            f"params.{SHEETS} is given with params.{SHEETS_KEYED_BY}, the name of"
            " the column the reader adds, holding each row's sheet's name, as rows"
            " of two sheets may share every other key"
        )
        raise LayoutError(msg)
    if len(read) < FEWEST_SHEETS:
        msg = (
            f"params.{SHEETS} names {FEWEST_SHEETS} sheets at least, as one is"
            f" params.{SHEET}'s to name: {read[0]}"
        )
        raise LayoutError(msg)
    named = [*read, *(passed_over or ())]
    repeated = sorted({sheet for sheet in named if named.count(sheet) > 1})
    if repeated:
        msg = (
            f"params.{SHEETS} and params.{SHEETS_PASSED_OVER} name"
            f" {parted(texts=repeated)} more than once"
        )
        raise LayoutError(msg)
    return SheetSet(read=read, keyed_by=keyed_by, passed_over=passed_over or ())


def layouts_of(*, source: Source) -> tuple[SheetLayout, ...]:
    # The layout of the table on each sheet it is read from: the one
    # params.sheet names, or each params.sheets names, each alike
    sheets = sheet_set_of(source=source)
    if sheets is None:
        return (layout_of(source=source),)
    return tuple(layout_on(source=source, sheet=sheet) for sheet in sheets.read)

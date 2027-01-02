from typing import TYPE_CHECKING

from pydantic import Field

from fryer.core.frozen import FrozenModel
from fryer.core.sheet_layout import LayoutError, text_of

if TYPE_CHECKING:
    from fryer.core.declaration import Source

# The params of a table whose column of periods gives each quarter by its last
# month and the last two digits of its year, as the ONS's workforce jobs write
# Jun 59 for the quarter to June 1959: the column the table declares, and the
# year, in full, of the quarter its first cell gives, as 1959, which says the
# century its two digits stand for; each cell below is a quarter on from the
# one above it, so its year in full follows from the first, and a release
# that starts its column in another year fails the build. Here, not with the
# other layout params, as a table of no such column reads neither
QUARTER_CELLS = "quarter_cells"
QUARTERS_FROM = "quarters_from"
# How the reader writes each quarter, as the table declares its column's
# time_format: its last month as %b writes it and its year in full, Jun 1959,
# so each is cast to the date that starts its last month
QUARTER_FORMAT = "%b %Y"


class QuarterCells(FrozenModel):
    # The column of quarters, and the year of its first cell's quarter
    column: str = Field(min_length=1)
    first_year: int = Field(ge=1)


def quarter_cells_of(*, source: Source) -> QuarterCells | None:
    # None when neither is given, so every cell is read as it is written, as
    # before; each says nothing without the other
    column = text_of(
        source=source,
        name=QUARTER_CELLS,
        says="the name of the column the table declares",
    )
    first = source.params.get(QUARTERS_FROM)
    if column is None and first is None:
        return None
    if column is None or first is None:
        msg = (
            f"params.{QUARTER_CELLS} and params.{QUARTERS_FROM} are given together:"
            " the column of quarters the table declares, and the year of its first"
        )
        raise LayoutError(msg)
    # True is no number, though Python takes it for 1
    if isinstance(first, bool) or not isinstance(first, int) or first < 1:
        msg = (
            f"params.{QUARTERS_FROM} is the year, in full, of the quarter the first"
            f" cell of params.{QUARTER_CELLS} gives by its last two digits: a whole"
            " number, as 1959"
        )
        raise LayoutError(msg)
    return QuarterCells(column=column, first_year=first)

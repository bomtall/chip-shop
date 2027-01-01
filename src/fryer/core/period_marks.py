from typing import TYPE_CHECKING

from fryer.core.frozen import FrozenModel
from fryer.core.sheet_layout import MARKED_REVISED

if TYPE_CHECKING:
    from fryer.core.declaration import Table

# The marks a period may be given among the notes in square brackets after
# it, in a header cell of period columns, as 2024 [r] [p], or in a cell of a
# column of periods, as Aug 2026 [r]: that its figures are revised, or
# provisional. As the owners decided on 2026-12-31, nothing the publisher says
# is lost, so a table that declares a mark's column keeps it there, true for
# every figure of a period given the mark and false for every other; one that
# declares neither reads its periods less their notes, as before. Said here,
# not in fryer.core.sheet_layout, which the fetches that find a workbook
# read, so a mark kept moves no fetch's hash; the revision's is kept in the
# column params.revision_marks adds, named there
MARKED_PROVISIONAL = "marked_provisional"


class PeriodMark(FrozenModel):
    # A mark as a note writes it, and the column a table keeps it in
    note: str
    column: str


REVISED = PeriodMark(note="[r]", column=MARKED_REVISED)
PROVISIONAL = PeriodMark(note="[p]", column=MARKED_PROVISIONAL)
PERIOD_MARKS = (REVISED, PROVISIONAL)
# Each column the reader of a table's periods may add
MARK_COLUMNS = tuple(mark.column for mark in PERIOD_MARKS)


def declared_marks(*, table: Table) -> list[PeriodMark]:
    # The marks the table keeps: those whose column it declares
    return [mark for mark in PERIOD_MARKS if mark.column in table.columns]

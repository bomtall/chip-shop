from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from fryer.core.declaration import Table

# A period whose header cell says its figures cover part of its year only,
# in round brackets after it, as the Home Office heads its latest calendar
# year until December's release gives it whole, 2026 (Q1 - Q3 only), which
# is read as the year it names, as whatever stands there is left out. As the
# owners decided on 2027-01-01, nothing the heading says is lost: a table of
# period columns that declares these columns keeps, for every figure of each
# period, whether its header says so, true or false, and the last quarter of
# its year it covers, null for a whole year; one that declares neither reads
# its periods as before. Said here, not in fryer.core.sheet_layout, which the
# fetches that find a workbook read, so a part year kept moves no fetch's
# hash
PART_YEAR = "part_year"
LAST_QUARTER = "last_quarter"
PART_YEAR_COLUMNS = (PART_YEAR, LAST_QUARTER)
# How a header says which quarters of its year it covers, in the round
# brackets after it: from the first to the last it covers, or the first
# alone, each by that last quarter, and no other wording, so the flag says no
# more than the heading does. In a table that keeps part years, round
# brackets that say anything else, as Q1 to Q3 only, Jan to Sep or
# provisional, fail the build, as they may be a part year reworded, which
# would be read as a whole one
QUARTERS_COVERED = {"Q1 only": 1, "Q1 - Q2 only": 2, "Q1 - Q3 only": 3}
# How a quarter is named, in capitals and with no spaces, so a note in square
# brackets after a period that names one, as [Q1 - Q3 only] or [quarters 1 to
# 3], fails the build in a table that keeps part years, rather than be left
# out as a note and the part year read as a whole one; a note that names
# none, as [r] or [Note 5], is left out as ever
QUARTER_NAMES = ("Q1", "Q2", "Q3", "Q4", "QUARTER")


def keeps_part_years(*, table: Table) -> bool:
    # Whether the table declares the flag, which the reader of its period
    # columns adds, the last quarter beside it
    return PART_YEAR in table.columns

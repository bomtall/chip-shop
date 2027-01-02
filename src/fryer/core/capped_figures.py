from typing import TYPE_CHECKING

from fryer.core.sheet_layout import parted_of

if TYPE_CHECKING:
    from fryer.core.declaration import Source

# The param of a source of a workbook's table whose figures may stand past a
# cap, as NHS England's referral to treatment writes a median or a percentile
# wait that falls past its last band of weeks as 104+, or 52+ before April
# 2021: the columns the table declares whose figures may be so, each parted
# from the next by a semicolon, as median_weeks; percentile_95_weeks. As the
# owners decided on 2027-01-02, such a figure is read as its number, 104, and
# the cap kept, true or false, in a column the reader adds beside each, named
# by the column's name and _capped, which the table declares, as a figure's
# revision mark is kept in marked_revised, so nothing the publisher says is
# lost. An XLS file writes the cap as text; an XLSX file holds the number
# under a format that shows it so, [<104]0.0;[>=104]"104+", and the sheet is
# read as it shows, by fryer.clean.cap_formats. Here, not in
# fryer.core.sheet_layout, which the fetches that find a workbook by its name
# read, so the param moves no fetch's hash
CAPPED_FIGURES = "capped_figures"
# What follows a figure past its cap, and what follows a column's name in the
# name of its flag
CAP_MARK = "+"
CAPPED = "_capped"


def capped_figures_of(*, source: Source) -> tuple[str, ...] | None:
    # None where not given, so every figure is read as written, as before
    return parted_of(
        source=source,
        name=CAPPED_FIGURES,
        says=f"the columns whose figures may stand past a cap, as 104{CAP_MARK},",
        empty="which names no column",
    )


def capped_flag(*, column: str) -> str:
    # The column the reader adds beside a column whose figures may be capped
    return f"{column}{CAPPED}"

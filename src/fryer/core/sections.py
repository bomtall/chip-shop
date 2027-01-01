from typing import TYPE_CHECKING

from pydantic import Field

from fryer.core.frozen import FrozenModel
from fryer.core.sheet_layout import PERIOD, LayoutError, parted_of

if TYPE_CHECKING:
    from fryer.core.declaration import Source

# The params of a source of publications whose file holds its table in
# sections, as NHS England's VTE risk assessment to 2019-20 holds its acute
# trusts apart from its independent providers. Each section is led by a row
# whose first field is its label, and which names a period over each group of
# columns in the group's first field, then a row naming the columns, each
# group's alike, then its rows, and last a row of its total, whose label is
# in any of the fields before the first group, its id fields. The labels are
# given as those rows write them, parted by a semicolon, as Acute Trusts;
# Independent Providers
SECTIONS = "sections"
# And how the row that ends each section's rows writes its label, in any of
# its id fields, as TOTAL, or TOTAL; Total where files write it either way:
# the section's total, passed over, as it is the sum of the rows kept
SECTION_TOTAL = "section_total"
# And how the period of each group of columns that totals the others starts,
# as Quarter, the starts parted by a semicolon: each such group is passed
# over, as its figures are the periods' summed
PERIOD_TOTALS = "period_totals"
# And the declared columns whose figures are written as percentages, each with
# a percent sign after its number, as 95.60%, parted by a semicolon: each
# figure is read as the number before its sign, as the source gives it
PERCENTAGES = "percentages"
PERCENT_SIGN = "%"
# And the texts a provider's row may give in place of a period's figures, as
# - or Nil return, parted by a semicolon: a group whose fields each give the
# same one is read with its figures null and that text beside them, so what
# the file says of the period is kept, not read as a figure missing
MARKS = "marks"
# The columns the reader adds: the label of each row's section, and each
# figure's period, as its group's heading names it, by the name a spreadsheet
# of period columns gives its period too; and where the source gives marks,
# the mark each group gives in place of its figures, null where it gives them
SECTION = "section"
SECTION_COLUMNS = (SECTION, PERIOD)
MARK = "mark"
# Each param, for a refusal to name where none is read
PARAMS = (SECTIONS, SECTION_TOTAL, PERIOD_TOTALS, PERCENTAGES, MARKS)


class Sections(FrozenModel):
    # How a file in sections is read: the label leading each section, the
    # labels of the row of each section's total, how the period of each group
    # of columns of totals starts, the columns written as percentages, and
    # the texts written in place of a period's figures
    labels: tuple[str, ...] = Field(min_length=1)
    totals: tuple[str, ...] = Field(min_length=1)
    period_totals: tuple[str, ...]
    percentages: tuple[str, ...]
    marks: tuple[str, ...]


def sections_of(*, source: Source) -> Sections | None:
    # None where the source gives no sections, so its file is read by its
    # header row or by position, as before. Each part of a param as one line,
    # as the reader reads a field it is held to
    labels = parted_of(
        source=source,
        name=SECTIONS,
        says="the label leading each section, the labels",
        empty="as a blank field leads no section",
    )
    if labels is None:
        given = [f"params.{name}" for name in PARAMS if name in source.params]
        if given:
            msg = (
                f"{', '.join(given)} says how a file in sections is read, so is"
                f" given only beside params.{SECTIONS}"
            )
            raise LayoutError(msg)
        return None
    repeated = sorted({label for label in labels if labels.count(label) > 1})
    if repeated:
        msg = f"params.{SECTIONS} names {', '.join(repeated)} more than once"
        raise LayoutError(msg)
    totals = parted_of(
        source=source,
        name=SECTION_TOTAL,
        says=(
            "how the row that ends each section's rows, its total, writes its"
            " label in any of its id fields, as TOTAL, the labels"
        ),
        empty="as a blank field ends no section",
    )
    if totals is None:
        msg = (
            f"params.{SECTION_TOTAL} is how the row that ends each section's rows,"
            " its total, writes its label, as TOTAL, which a file in sections gives"
        )
        raise LayoutError(msg)
    return Sections(
        labels=labels,
        totals=totals,
        period_totals=parted_of(
            source=source,
            name=PERIOD_TOTALS,
            says="how the period of each group of columns of totals starts, the starts",
            empty="which every period starts with",
        )
        or (),
        percentages=parted_of(
            source=source,
            name=PERCENTAGES,
            says="the name of each column written as percentages, the names",
            empty="as no column is named so",
        )
        or (),
        marks=parted_of(
            source=source,
            name=MARKS,
            says="each text written in place of a period's figures, the texts",
            empty="as a blank field is no figure",
        )
        or (),
    )

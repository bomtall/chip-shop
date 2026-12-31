from typing import TYPE_CHECKING

from pydantic import Field

from fryer.core.frozen import FrozenModel
from fryer.core.sheet_layout import PERIOD

if TYPE_CHECKING:
    from fryer.core.declaration import Source

# The params of a source of publications whose file holds its table in
# sections, as NHS England's VTE risk assessment to 2019-20 holds its acute
# trusts apart from its independent providers. Each section is led by a row
# whose first field is its label, and which names a period over each group of
# columns in the group's first field, then a row naming the columns, each
# group's alike, then its rows, and last a row of its total. The labels are
# given as those rows write them, parted by a semicolon, as Acute Trusts;
# Independent Providers
SECTIONS = "sections"
PARTED_BY = ";"
# And the first field of the row that ends each section's rows, as TOTAL:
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
# The columns the reader adds: the label of each row's section, and each
# figure's period, as its group's heading names it, by the name a spreadsheet
# of period columns gives its period too
SECTION = "section"
SECTION_COLUMNS = (SECTION, PERIOD)
# Each param, for a refusal to name where none is read
PARAMS = (SECTIONS, SECTION_TOTAL, PERIOD_TOTALS, PERCENTAGES)


class SectionsError(Exception):
    pass


class Sections(FrozenModel):
    # How a file in sections is read: the label leading each section, the
    # first field of the row of each section's total, how the period of each
    # group of columns of totals starts, and the columns written as percentages
    labels: tuple[str, ...] = Field(min_length=1)
    total: str = Field(min_length=1)
    period_totals: tuple[str, ...]
    percentages: tuple[str, ...]


def sections_of(*, source: Source) -> Sections | None:
    # None where the source gives no sections, so its file is read by its
    # header row or by position, as before
    labels = _parted_of(source=source, name=SECTIONS, says="the label of each section")
    if labels is None:
        given = [f"params.{name}" for name in PARAMS if name in source.params]
        if given:
            msg = (
                f"{', '.join(given)} says how a file in sections is read, so is"
                f" given only beside params.{SECTIONS}"
            )
            raise SectionsError(msg)
        return None
    repeated = sorted({label for label in labels if labels.count(label) > 1})
    if repeated:
        msg = f"params.{SECTIONS} names {', '.join(repeated)} more than once"
        raise SectionsError(msg)
    total = _parted_of(
        source=source,
        name=SECTION_TOTAL,
        says="the first field of the row of each section's total",
    )
    if total is None or len(total) > 1:
        msg = (
            f"params.{SECTION_TOTAL} is the first field of the row that ends each"
            f" section's rows, its total, as TOTAL, which a file in sections gives"
        )
        raise SectionsError(msg)
    return Sections(
        labels=labels,
        total=total[0],
        period_totals=_parted_of(
            source=source,
            name=PERIOD_TOTALS,
            says="how the period of each group of columns of totals starts",
        )
        or (),
        percentages=_parted_of(
            source=source,
            name=PERCENTAGES,
            says="the name of each column written as percentages",
        )
        or (),
    )


def _parted_of(*, source: Source, name: str, says: str) -> tuple[str, ...] | None:
    # None when not given. Each part as one line, as a field is read, so a
    # part is declared as the file writes it, whatever its spaces
    text = source.params.get(name)
    if text is None:
        return None
    parts = (
        tuple(" ".join(part.split()) for part in text.split(PARTED_BY))
        if isinstance(text, str)
        else ()
    )
    if not (parts and all(parts)):
        msg = (
            f"params.{name} is text, {says}, each parted from the next by"
            f" {PARTED_BY}, and none of them empty: {text!r}"
        )
        raise SectionsError(msg)
    return parts

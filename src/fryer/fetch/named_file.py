from typing import TYPE_CHECKING, ClassVar, Protocol

from pydantic import Field, ValidationError

from fryer.core.frozen import FrozenModel
from fryer.core.sheet_layout import (
    AFTER_PERIODS,
    BEFORE_PERIODS,
    FIGURE_COMMAS,
    FIRST_ROW,
    FOOTER,
    GROUP_MEMBERS,
    GROUP_NAMED_BY,
    GROUP_ROWS,
    GROUP_ROWS_BY,
    HEADER,
    KEYLESS_ROWS,
    KEYLESS_SUBTOTALS,
    MONTH_PERIODS,
    PERIOD_CELLS,
    PERIOD_COLUMNS,
    PERIOD_UNIT,
    REVISION_MARKS,
    ROLLING_PERIODS,
    ROWS_ELSEWHERE,
    ROWS_ELSEWHERE_BY,
    SHEET,
    TITLE,
    UNITS_ROW,
)
from fryer.fetch.errors import FetchError
from fryer.fetch.http_file import MEDIA_TYPE

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fryer.core.declaration import Source

# The parameters a pattern that finds its file by its name reads beside
# http_file's media_type: how the filename of the file a key reads starts and
# ends, as a release writes its period between them, as in
# elec_region_stacked_2005-2025.csv
FILENAME_PREFIX = "filename_prefix"
FILENAME_SUFFIX = "filename_suffix"


class Wanted(FrozenModel):
    # What a source says of the file its key reads, its params and no others,
    # so a param the pattern does not read is not taken as read: the type the
    # file is served as, so an error page is refused, and how its filename
    # starts and ends, which stay as each release names the file anew
    SAYS: ClassVar[str] = (
        "the type its file is served as, and how the file's name starts and ends"
    )
    media_type: str = Field(alias=MEDIA_TYPE, min_length=1, strict=True)
    prefix: str = Field(alias=FILENAME_PREFIX, min_length=1, strict=True)
    suffix: str = Field(alias=FILENAME_SUFFIX, min_length=1, strict=True)

    def fits(self, *, filename: str) -> bool:
        # Long enough for both, so neither is read from the other's letters
        return (
            len(filename) >= len(self.prefix) + len(self.suffix)
            and filename.startswith(self.prefix)
            and filename.endswith(self.suffix)
        )


class WantedTable(Wanted):
    # As Wanted, and how the build reads the file's table, which the fetch does
    # not: where it is, which a source of a workbook's table may not leave out;
    # whether the row below its header gives its columns' units and whether its
    # periods are columns, each false when left out, as the build reads it; and
    # the row its rows start in, below its totals and a blank row, the unit its
    # periods' header cells give, how its sheet's title reads, how the line
    # below its rows starts, which column's cells are periods, which are
    # periods of three months running, how many rows name no key and carry
    # nothing, how many name no key and are subtotals, how each column after
    # its periods starts and each before them reads, which rows another
    # declaration reads, by the labels a column gives, how a period of a second
    # kind is headed, and which rows lead a group of the rows below them, by
    # the labels a column gives, which column names each group and which rows
    # each leads, where the source says; and whether a comma parts its figures'
    # thousands and a revision's mark may follow a figure, false when left out.
    # Said once, for every pattern that finds its workbook by its name
    SAYS: ClassVar[str] = (
        "the type its file is served as, how the file's name starts and ends, the"
        " sheet and first header cell of its table, whether the row below its"
        " header gives its columns' units and whether its periods are columns,"
        " each true or false, and the number of the row its rows start in, the"
        " unit its periods' header cells give,"
        " how its sheet's title reads, how the line below its rows starts, its"
        " column of periods written as people write them, its column of periods"
        " of three months running, how many of its rows"
        " have an empty cell in their key and carry nothing, how many have one"
        " and are subtotals of others, how each column after its periods"
        " starts and each before them reads, the labels of the rows another"
        " declaration reads and the column that gives them, how a period of a"
        " second kind is headed, and the labels of the rows that lead a group,"
        " the column that gives them and the column that names each group, and"
        " the rows each leads, if it says, and whether a comma parts its"
        " figures' thousands and a revision's mark may follow a figure, true or"
        " false"
    )
    sheet: str = Field(alias=SHEET, min_length=1, strict=True)
    header: str = Field(alias=HEADER, min_length=1, strict=True)
    units_row: bool = Field(alias=UNITS_ROW, default=False, strict=True)
    first_row: int | None = Field(default=None, alias=FIRST_ROW, ge=1, strict=True)
    period_columns: bool = Field(alias=PERIOD_COLUMNS, default=False, strict=True)
    period_unit: str | None = Field(
        default=None, alias=PERIOD_UNIT, min_length=1, strict=True
    )
    title: str | None = Field(default=None, alias=TITLE, min_length=1, strict=True)
    footer: str | None = Field(default=None, alias=FOOTER, min_length=1, strict=True)
    period_cells: str | None = Field(
        default=None, alias=PERIOD_CELLS, min_length=1, strict=True
    )
    rolling_periods: str | None = Field(
        default=None, alias=ROLLING_PERIODS, min_length=1, strict=True
    )
    keyless_rows: int | None = Field(
        default=None, alias=KEYLESS_ROWS, ge=1, strict=True
    )
    keyless_subtotals: int | None = Field(
        default=None, alias=KEYLESS_SUBTOTALS, ge=1, strict=True
    )
    figure_commas: bool = Field(alias=FIGURE_COMMAS, default=False, strict=True)
    revision_marks: bool = Field(alias=REVISION_MARKS, default=False, strict=True)
    after_periods: str | None = Field(
        default=None, alias=AFTER_PERIODS, min_length=1, strict=True
    )
    before_periods: str | None = Field(
        default=None, alias=BEFORE_PERIODS, min_length=1, strict=True
    )
    rows_elsewhere: str | None = Field(
        default=None, alias=ROWS_ELSEWHERE, min_length=1, strict=True
    )
    rows_elsewhere_by: str | None = Field(
        default=None, alias=ROWS_ELSEWHERE_BY, min_length=1, strict=True
    )
    month_periods: str | None = Field(
        default=None, alias=MONTH_PERIODS, min_length=1, strict=True
    )
    group_rows: str | None = Field(
        default=None, alias=GROUP_ROWS, min_length=1, strict=True
    )
    group_rows_by: str | None = Field(
        default=None, alias=GROUP_ROWS_BY, min_length=1, strict=True
    )
    group_named_by: str | None = Field(
        default=None, alias=GROUP_NAMED_BY, min_length=1, strict=True
    )
    group_members: str | None = Field(
        default=None, alias=GROUP_MEMBERS, min_length=1, strict=True
    )


def wanted_of[Params: Wanted](*, source: Source, model: type[Params]) -> Params:
    # Before a byte is fetched, so a source that does not say which file it
    # reads asks nothing of the page
    try:
        return model.model_validate(source.params)
    except ValidationError as error:
        fields = model.model_fields.values()
        required = [each for each in fields if each.is_required()]
        needed = [f"params.{each.alias}" for each in required]
        optional = [f"params.{each.alias}" for each in fields if not each.is_required()]
        # Each text, unless the model needs a number too, which its SAYS names
        texts = all(each.annotation is str for each in required)
        kind = ", each text," if texts else ","
        may = (
            f" but {_listed(names=optional)}, which may be left out" if optional else ""
        )
        msg = (
            f"{source.fetch} needs {_listed(names=needed)}{kind} and no"
            f" others{may}: {model.SAYS}: {error}"
        )
        raise FetchError(msg) from error


def _listed(*, names: Sequence[str]) -> str:
    # One name alone, or the last after and
    *rest, last = names
    return f"{', '.join(rest)} and {last}" if rest else last


class Named(Protocol):
    # A file a page offers, by its name
    @property
    def filename(self) -> str: ...


def chosen[File: Named](
    *, offered: Sequence[File], wanted: Wanted, holder: str, verb: str
) -> File:
    """Choose the one file offered whose name is as wanted.

    holder names what offers the files, as a page's url, and verb says how,
    as attaches, so a refusal reads as the page does. None so named is
    refused, naming the files offered, so a release that names its file anew
    can be declared again without asking the page by hand, and more than one,
    naming those, as which one a key reads is not for a run to guess.
    """
    fitting = [each for each in offered if wanted.fits(filename=each.filename)]
    match fitting:
        case [one]:
            return one
        case []:
            msg = (
                f"{holder} {verb} no file named {wanted.prefix}...{wanted.suffix};"
                f" the files it {verb}: {_names(of=offered)}"
            )
        case _:
            msg = (
                f"{holder} {verb} {len(fitting)} files named"
                f" {wanted.prefix}...{wanted.suffix}, so which one a key reads is"
                f" not known: {_names(of=fitting)}"
            )
    raise FetchError(msg)


def _names(*, of: Sequence[Named]) -> str:
    return ", ".join(each.filename for each in of) or "none"

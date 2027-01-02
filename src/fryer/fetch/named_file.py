from dataclasses import dataclass
from typing import TYPE_CHECKING, ClassVar, Protocol, Self
from urllib.parse import unquote

from pydantic import Field, ValidationError, model_validator

from fryer.core.frozen import FrozenModel
from fryer.core.header_blanks import BLANK_COLUMNS, UNHEADED_COLUMNS
from fryer.core.period import Step, key_of, period_on
from fryer.core.quarter_cells import QUARTER_CELLS, QUARTERS_FROM
from fryer.core.release_names import FILENAME_DATE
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
from fryer.core.sheet_set import SHEETS, SHEETS_KEYED_BY, SHEETS_PASSED_OVER
from fryer.fetch.errors import FetchError
from fryer.fetch.http_file import MEDIA_TYPE
from fryer.fetch.released import released_on

if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import date

    from fryer.core.declaration import Source

# The parameters a pattern that finds its file by its name reads beside
# http_file's media_type: how the filename of the file a key reads starts and
# ends, as a release writes its period between them, as in
# elec_region_stacked_2005-2025.csv
FILENAME_PREFIX = "filename_prefix"
FILENAME_SUFFIX = "filename_suffix"
# How many months before the clock's the newest file may be named for, as a
# source publishes its figures some weeks or months after they end. A file
# named for none of them fails, so a source that stops, or names its file
# anew, is not read from an older file without a word
MONTHS_BACK = "months_back"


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
    # not: where it is, which a source of a workbook's table may not leave out,
    # on one sheet, or across several, with the column naming each row's and
    # the workbook's other sheets;
    # whether the row below its header gives its columns' units and whether its
    # periods are columns, each false when left out, as the build reads it; and
    # the row its rows start in, below its totals and a blank row, the
    # columns its header leaves blank, read by a name given or blank
    # throughout, the unit its periods' header cells give, how its sheet's
    # title reads, how the line below its rows starts, which column's cells
    # are periods, which are periods of three months running, which are
    # quarters and the year of the first, how many rows name no key and carry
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
        " columns whose header cell is blank, by the names they are read by, and"
        " those blank throughout, the unit its periods' header cells give,"
        " how its sheet's title reads, how the line below its rows starts, its"
        " column of periods written as people write them, its column of periods"
        " of three months running, its column of quarters and the year of the"
        " first, how many of its rows"
        " have an empty cell in their key and carry nothing, how many have one"
        " and are subtotals of others, how each column after its periods"
        " starts and each before them reads, the labels of the rows another"
        " declaration reads and the column that gives them, how a period of a"
        " second kind is headed, and the labels of the rows that lead a group,"
        " the column that gives them and the column that names each group, and"
        " the rows each leads, if it says, and whether a comma parts its"
        " figures' thousands and a revision's mark may follow a figure, true or"
        " false; the sheets of its table may be given in place of its sheet,"
        " with the column naming each row's sheet and the workbook's other"
        " sheets"
    )
    sheet: str | None = Field(default=None, alias=SHEET, min_length=1, strict=True)
    header: str = Field(alias=HEADER, min_length=1, strict=True)
    units_row: bool = Field(alias=UNITS_ROW, default=False, strict=True)
    first_row: int | None = Field(default=None, alias=FIRST_ROW, ge=1, strict=True)
    unheaded_columns: str | None = Field(
        default=None, alias=UNHEADED_COLUMNS, min_length=1, strict=True
    )
    blank_columns: str | None = Field(
        default=None, alias=BLANK_COLUMNS, min_length=1, strict=True
    )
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
    quarter_cells: str | None = Field(
        default=None, alias=QUARTER_CELLS, min_length=1, strict=True
    )
    quarters_from: int | None = Field(
        default=None, alias=QUARTERS_FROM, ge=1, strict=True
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
    sheets: str | None = Field(default=None, alias=SHEETS, min_length=1, strict=True)
    sheets_keyed_by: str | None = Field(
        default=None, alias=SHEETS_KEYED_BY, min_length=1, strict=True
    )
    sheets_passed_over: str | None = Field(
        default=None, alias=SHEETS_PASSED_OVER, min_length=1, strict=True
    )

    @model_validator(mode="after")
    def _sheet_or_sheets(self) -> Self:
        # Where the table is, which may not be left out
        if (self.sheet is None) == (self.sheets is None):
            msg = (
                f"params.{SHEET} or params.{SHEETS} is given, and not both: the"
                " sheet a key's table is on, or the sheets it is read across"
            )
            raise ValueError(msg)
        return self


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


class Dated(FrozenModel):
    # How a page dates each edition of a file it offers beside those before it,
    # each under a name of the day it was published: how that day is written
    # between the name's start and end, in strftime codes, and how many months
    # before the clock's the newest may be of
    written: str
    months_back: int


# What a source says of how its page dates each edition, for a refusal to name
DATED_SAYS = (
    "how the day between the start and end of the file's name is written, in"
    " strftime codes, and how many months before the clock's the newest may be"
    " of, a whole number, if the page offers each edition beside those before it"
)


class WantedOffered(Wanted):
    # As Wanted, of a file chosen among those a page offers, and how the page
    # dates each edition, where it offers each beside those before it, so the
    # newest is chosen, each given with the other; None where the page offers
    # one file so named
    SAYS: ClassVar[str] = (
        "the type its file is served as, how the file's name starts and ends, and"
        f" {DATED_SAYS}"
    )
    written: str | None = Field(
        default=None, alias=FILENAME_DATE, min_length=1, strict=True
    )
    months_back: int | None = Field(default=None, alias=MONTHS_BACK, ge=0, strict=True)

    @model_validator(mode="after")
    def _dated_whole(self) -> Self:
        if (self.written is None) != (self.months_back is None):
            msg = (
                f"params.{FILENAME_DATE} and params.{MONTHS_BACK} are given together,"
                " how a page dates each edition and how old its newest may be"
            )
            raise ValueError(msg)
        return self

    def dated(self) -> Dated | None:
        if self.written is None or self.months_back is None:
            return None
        return Dated(written=self.written, months_back=self.months_back)


class WantedOfferedTable(WantedTable, WantedOffered):
    # As WantedTable, of a workbook chosen among those a page offers, as
    # WantedOffered is, so the newest edition of one is read; ons_dataset's is
    # the newest edition its page names, so it reads WantedTable alone
    SAYS: ClassVar[str] = f"{WantedTable.SAYS}, and {DATED_SAYS}"


@dataclass(frozen=True, kw_only=True)
class Held:
    # What the newest of a page's editions is judged by: where the key was last
    # fetched from, None if it never was, and the day the page is read, by the
    # run's clock
    fetched: str | None
    today: date


@dataclass(frozen=True, kw_only=True)
class _Edition[File: Named]:
    # A file so named, and the day its name gives, None where it gives none
    # written so
    file: File
    day: date | None


def newest[File: Named](
    *,
    offered: Sequence[File],
    wanted: WantedOffered,
    holder: str,
    verb: str,
    held: Held,
) -> list[File]:
    """Keep, of the files so named, the editions of the newest day.

    Where the source says how the page dates each edition, as it names each
    beside those before it, by the day it was published, UKHHcons_17Sep26.ods
    by %d%b%y, the files so named are read as editions, and those of the
    newest day kept, for chosen to choose the one among; otherwise, or where
    none is so named, the files offered are kept as they are. holder and verb
    name what offers them, as chosen's do. A file so named whose name gives no
    day so written is refused, naming it, as which edition it is is not known.
    So is a newest of a month after the clock's, as a day mistyped would be;
    one older than the file the key was last fetched from, where that file is
    so named, so an edition withdrawn never puts readers back on the one
    before it without a word; and one more months before the clock's than the
    source allows, as an edition named otherwise would leave those
    before it so named, to be read without a word, as newest_month_file
    refuses an older month and a late one.
    """
    dated = wanted.dated()
    if dated is None:
        return list(offered)
    editions = [
        _Edition(
            file=each, day=_day(filename=each.filename, wanted=wanted, dated=dated)
        )
        for each in offered
        if wanted.fits(filename=each.filename)
    ]
    if not editions:
        return list(offered)
    undated = [each.file for each in editions if each.day is None]
    if undated:
        msg = (
            f"{holder} {verb} {_names(of=undated)}, named"
            f" {wanted.prefix}...{wanted.suffix} but with no day written as"
            f" {dated.written} between, so which edition each is, and which is"
            " newest, is not known"
        )
        raise FetchError(msg)
    latest = max(each.day for each in editions if each.day is not None)
    refused = (
        _ahead(latest=latest, held=held)
        or _older(latest=latest, wanted=wanted, dated=dated, held=held)
        or _late(latest=latest, dated=dated, held=held)
    )
    if refused is not None:
        msg = (
            f"{holder} {verb} no file named {wanted.prefix}...{wanted.suffix} {refused}"
        )
        raise FetchError(msg)
    return [each.file for each in editions if each.day == latest]


def _day(*, filename: str, wanted: Wanted, dated: Dated) -> date | None:
    # The day between a name's start and end, read whole, so a name that
    # gives more after it, as a file marked revised would, gives none
    between = filename.removeprefix(wanted.prefix).removesuffix(wanted.suffix)
    return released_on(name=between, names=(dated.written,))


def _older(*, latest: date, wanted: Wanted, dated: Dated, held: Held) -> str | None:
    # Why the newest is refused as older than the file the key was last
    # fetched from, by that file's name, the last part of its url; None where
    # it is not, or the key was never fetched, or last fetched from a file not
    # so named, as before its declaration moved it, or so named but of no day
    if held.fetched is None:
        return None
    filename = unquote(held.fetched.rpartition("/")[2])
    last = (
        _day(filename=filename, wanted=wanted, dated=dated)
        if wanted.fits(filename=filename)
        else None
    )
    if last is None or latest >= last:
        return None
    return (
        f"of {last} or later, the day of {held.fetched}, which the key was last"
        f" fetched from, its newest being of {latest}: no older file is taken for"
        " the newest"
    )


def _ahead(*, latest: date, held: Held) -> str | None:
    # Why the newest is refused as of a month after the clock's, as a day
    # mistyped would be, which would be taken for the newest and then held to,
    # as no file after it is newer; None where it is not. newest_month_file
    # asks after no month after the clock's
    now = period_on(step=Step.MONTH, day=held.today)
    if period_on(step=Step.MONTH, day=latest) <= now:
        return None
    return (
        f"of {key_of(step=Step.MONTH, period=now)}, the clock's month, or before,"
        f" its newest being of {latest}, after it: a day mistyped, as 17Sep62 for"
        " 17Sep26, which would be taken for the newest"
    )


def _late(*, latest: date, dated: Dated, held: Held) -> str | None:
    # Why the newest is refused as of more months before the clock's than the
    # source allows; None where it is not
    now = period_on(step=Step.MONTH, day=held.today)
    if now - period_on(step=Step.MONTH, day=latest) <= dated.months_back:
        return None
    earliest = key_of(step=Step.MONTH, period=now - dated.months_back)
    return (
        f"of {earliest} or later, params.{MONTHS_BACK}'s {dated.months_back}"
        f" months before the clock's month, {key_of(step=Step.MONTH, period=now)},"
        f" its newest being of {latest}: an edition late, or one named otherwise,"
        " which those before it would hide"
    )

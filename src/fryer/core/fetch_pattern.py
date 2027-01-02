from enum import StrEnum, auto
from typing import TYPE_CHECKING

from fryer.core.capped_figures import CAPPED_FIGURES, capped_figures_of, capped_flag
from fryer.core.declaration import DiscoveredKeys, DType, PageListing
from fryer.core.header_blanks import UNHEADED_COLUMNS, header_blanks_of
from fryer.core.key_marks import KEY_MARKS, key_marks_of
from fryer.core.part_years import LAST_QUARTER, PART_YEAR, PART_YEAR_COLUMNS
from fryer.core.passed_revisions import (
    REVISIONS_PASSED_OVER,
    PassedRevisionsError,
    revisions_passed_over_of,
)
from fryer.core.period_marks import MARK_COLUMNS, declared_marks
from fryer.core.publications import KEY_MARKED, KEY_REVISED_ON
from fryer.core.quarter_cells import QUARTER_CELLS, QUARTER_FORMAT, quarter_cells_of
from fryer.core.revision_dating import (
    REVISIONS_DATED_BY,
    RevisionDating,
    RevisionDatingError,
    revision_dating_of,
)
from fryer.core.sections import (
    MARK,
    MARKS,
    PERCENTAGES,
    SECTION_COLUMNS,
    SECTIONS,
    sections_of,
)
from fryer.core.sheet_layout import (
    ADDED,
    FIGURE_COMMAS,
    GROUP_MEMBERS,
    GROUP_NAME,
    GROUP_NAMED_BY,
    GROUP_ROWS,
    GROUP_ROWS_BY,
    KEYLESS_ROWS,
    KEYLESS_SUBTOTALS,
    MARKED_REVISED,
    MONTH_ADDED,
    MONTH_NAMED,
    MONTH_PERIODS,
    PERIOD,
    PERIOD_CELLS,
    PERIOD_COLUMNS,
    PERIOD_MONTH,
    PERIOD_UNIT,
    REVISION_MARKS,
    ROLLING_PERIODS,
    ROWS_ELSEWHERE,
    ROWS_ELSEWHERE_BY,
    SHEET,
    VALUE,
    LayoutError,
    after_periods_of,
    before_periods_of,
    figure_commas_of,
    group_rows_of,
    keyless_rows_of,
    keyless_subtotals_of,
    month_periods_of,
    parted,
    period_cells_of,
    period_columns_of,
    period_unit_of,
    revision_marks_of,
    rolling_periods_of,
    rows_elsewhere_of,
)
from fryer.core.sheet_set import (
    SHEETS,
    SHEETS_KEYED_BY,
    SHEETS_PASSED_OVER,
    layouts_of,
    sheet_set_of,
)
from fryer.core.vocabulary import NUMBER_DTYPES
from fryer.core.wordpress_fields import (
    FIELDS_FIELD,
    PUBLISHED_FIELD,
    asks_when_published,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.core.declaration import Declaration, Source, Table
    from fryer.core.key_marks import KeyMarks
    from fryer.core.sections import Sections

# Kept out of fryer.core.declaration, which every build reaches, so a new
# pattern changes the code hash of no build, and checked as a declaration loads


class FetchPattern(StrEnum):
    # The fetch patterns the runner has, named as a source's fetch names them. A
    # source may name another, which is refused before anything is fetched
    HTTP_FILE = auto()
    # One zip per key, from which the build reads the members it names
    HTTP_ZIP = auto()
    ARCGIS_PAGED = auto()
    # The World Bank's Indicators API, every record of one indicator a key
    WORLD_BANK_PAGED = auto()
    # One file of an ONS time series dataset, a column per series, which the
    # build reads as a row per value
    ONS_TIME_SERIES = auto()
    # WHO's Global Health Observatory OData API, every record of one indicator
    # a key, in one answer
    GHO_ODATA = auto()
    # One file a GOV.UK page attaches, found through the page each time, as each
    # release attaches its file anew
    GOVUK_ATTACHMENT = auto()
    # One zip per key, as for http_zip, of SDMX-CSV that writes a row for each
    # group of series beside those of its observations, which the build
    # carries the group's attributes onto
    SDMX_GROUPED_ZIP = auto()
    # The UKHSA data dashboard's API, every record of one metric a key
    UKHSA_PAGED = auto()
    # One workbook, XLSX, ODS or XLS, from whose sheet the build reads the table
    # its source says is there
    HTTP_SPREADSHEET = auto()
    # One workbook an ONS dataset's page links to, found through the page each
    # time, as each release names its file anew, and read as http_spreadsheet's
    ONS_DATASET = auto()
    # One workbook a GOV.UK page attaches, found through the page as for
    # govuk_attachment, and read as http_spreadsheet's is
    GOVUK_SPREADSHEET = auto()
    # One zip per key, as for http_zip, whose members' header row leaves
    # labels holding commas unquoted, so the build checks it as written
    # against the declared names and reads the rows by position
    UNQUOTED_HEADER_ZIP = auto()
    # One file of text, as for http_file, from a source that republishes a
    # period's file beside the one it supersedes: each publication is a key of
    # its own, which the build adds to each row, so every file is kept and a
    # revision is a new key rather than a listing that fails
    HTTP_PUBLICATIONS = auto()
    # One file of text named for the month its figures run to, the newest
    # the source holds, found by asking after each month's name back from the
    # clock's, as no page lists it at a url that lasts, and read as
    # http_file's is
    NEWEST_MONTH_FILE = auto()


# The params the config-driven build of a workbook's table alone reads: how
# many of its rows have no key and carry nothing, how many have no key and are
# subtotals, how its figures are written as text, which may stand past a cap,
# which of its rows another declaration reads, which lead a group of the rows
# below them, and which sheets it is read across
BUILT_PARAMS = (
    KEYLESS_ROWS,
    KEYLESS_SUBTOTALS,
    FIGURE_COMMAS,
    REVISION_MARKS,
    CAPPED_FIGURES,
    ROWS_ELSEWHERE,
    ROWS_ELSEWHERE_BY,
    GROUP_ROWS,
    GROUP_ROWS_BY,
    GROUP_NAMED_BY,
    GROUP_MEMBERS,
    SHEETS,
    SHEETS_KEYED_BY,
    SHEETS_PASSED_OVER,
)

# The patterns that fetch features, a shape and its properties each, so the
# config-driven build of their tables reads a shape into a geometry column
FEATURE_PATTERNS = frozenset({FetchPattern.ARCGIS_PAGED})


class LayoutReader(StrEnum):
    # What reads a spreadsheet pattern's layout: its build alone, so a source
    # whose workbook no table is read from may leave it out, or its fetch too,
    # which finds its file by params that carry the layout, and refuses a
    # source without it
    BUILD = auto()
    FETCH = auto()


# The patterns whose build reads a table from a workbook's sheet, where its
# source's layout says, each with what reads that layout. Said here, as which
# params a pattern's fetch reads is the fetch's own, which nothing in
# fryer.core imports; a test holds each to its fetch
SPREADSHEET_PATTERNS: Mapping[FetchPattern, LayoutReader] = {
    FetchPattern.HTTP_SPREADSHEET: LayoutReader.BUILD,
    FetchPattern.ONS_DATASET: LayoutReader.FETCH,
    FetchPattern.GOVUK_SPREADSHEET: LayoutReader.FETCH,
}


def pattern_problems(*, declaration: Declaration) -> list[str]:
    # The config-driven build reads a shape from each feature a feature pattern
    # fetches, and text from any other, so a table that does not fit its
    # pattern is refused as it loads, not when it builds after its fetch has run
    source = declaration.source
    # A source of publications that could not date, pass over or tell them
    # apart is refused first, then one whose file in sections, or whose key's
    # mark, would not be read as it says
    problems = (
        _revision_dating_problems(declaration=declaration)
        or _passed_revisions_problems(declaration=declaration)
        or _publication_problems(declaration=declaration)
        or _sections_problems(declaration=declaration)
        or _key_marks_problems(declaration=declaration)
    )
    if source is None or problems:
        return problems
    return _unread_problems(declaration=declaration, source=source) or _fitted_problems(
        declaration=declaration, source=source
    )


def _fitted_problems(*, declaration: Declaration, source: Source) -> list[str]:
    table = declaration.table
    if table is None or declaration.build is not None:
        # No table is read, but a fetch that reads the layout still needs it
        fetched = SPREADSHEET_PATTERNS.get(source.fetch) == LayoutReader.FETCH
        return _layout_problems(source=source) if fetched else []
    shapes = table.shapes()
    features = source.fetch in FEATURE_PATTERNS
    if features and not shapes:
        msg = (
            f"table: {source.fetch} fetches features, each with a shape, so the"
            " table needs a geometry column to read it into"
        )
        return [msg]
    if shapes and not features:
        msg = (
            f"table.columns: {source.fetch} fetches no shapes, so the table can"
            f" have no geometry column, as {', '.join(shapes)} is"
        )
        return [msg]
    if source.fetch in SPREADSHEET_PATTERNS:
        return _spreadsheet_problems(source=source, table=table)
    unquoted = source.fetch == FetchPattern.UNQUOTED_HEADER_ZIP
    return _unquoted_header_problems(source=source, table=table) if unquoted else []


def _unread_problems(*, declaration: Declaration, source: Source) -> list[str]:
    # Only the config-driven build of a workbook's table passes over its rows
    # with no key or that another declaration reads, and reads its figures
    # written as text, so a param of any that no build reads is refused,
    # whatever it gives, not left unread
    read = (
        declaration.table is not None
        and declaration.build is None
        and source.fetch in SPREADSHEET_PATTERNS
    )
    if read:
        return []
    return [
        f"source.params: params.{name} is read by the config-driven build of a"
        " workbook's table alone, so a source of no table, of one with a build of"
        " its own, or of no workbook, gives none"
        for name in BUILT_PARAMS
        if name in source.params
    ]


def _revision_dating_problems(*, declaration: Declaration) -> list[str]:
    # How a revision is dated is said of a source of publications alone
    source = declaration.source
    if source is None or REVISIONS_DATED_BY not in source.params:
        return []
    pattern = FetchPattern.HTTP_PUBLICATIONS
    if source.fetch != pattern:
        msg = (
            f"source.params: params.{REVISIONS_DATED_BY} says how {pattern} dates"
            " each revision it keys, so a source of another pattern gives none"
        )
        return [msg]
    try:
        revision_dating_of(source=source)
    except RevisionDatingError as error:
        return [f"source.params: {error}"]
    return []


def _passed_revisions_problems(*, declaration: Declaration) -> list[str]:
    # Which revisions a listing passes over is said of a source of
    # publications alone, each by a revision's key
    source = declaration.source
    if source is None or REVISIONS_PASSED_OVER not in source.params:
        return []
    pattern = FetchPattern.HTTP_PUBLICATIONS
    if source.fetch != pattern:
        msg = (
            f"source.params: params.{REVISIONS_PASSED_OVER} names revisions"
            f" {pattern} would key, so a source of another pattern gives none"
        )
        return [msg]
    try:
        revisions_passed_over_of(source=source)
    except PassedRevisionsError as error:
        return [f"source.params: {error}"]
    return []


def _publication_problems(*, declaration: Declaration) -> list[str]:
    # A revision is keyed by the day the page linking to it was published,
    # which a listing of WordPress pages alone reads, where it asks for it, or
    # by the day the heading it is linked under says, which such a listing
    # reads too, and its rows are told from the first file's by that day,
    # without which the rows of a period's files would be given alike
    pattern = FetchPattern.HTTP_PUBLICATIONS
    source, keys, table = declaration.source, declaration.keys, declaration.table
    if source is None or source.fetch != pattern:
        return []
    if not (isinstance(keys, DiscoveredKeys) and isinstance(keys.listing, PageListing)):
        msg = (
            f"keys: {pattern} keys each revision by when the page linking to it"
            " was published, so its keys are discovered by a wordpress_pages"
            " listing"
        )
        return [msg]
    dated_by_page = revision_dating_of(source=source) == RevisionDating.PAGE
    if dated_by_page and not asks_when_published(listing=keys.listing):
        msg = (
            f"keys.listing.url: {pattern} keys each revision by when the page"
            " linking to it was published, so the listing asks for each page's"
            f" {PUBLISHED_FIELD}, which the url's {FIELDS_FIELD} leaves out"
        )
        return [msg]
    if (
        table is not None
        and declaration.build is None
        and KEY_REVISED_ON not in table.source_names().values()
    ):
        msg = (
            f"table: {pattern} keys each of a period's files apart, so the table"
            f" declares a column read from {KEY_REVISED_ON}, the day a revision was"
            " published, to tell their rows apart"
        )
        return [msg]
    return []


def _sections_problems(*, declaration: Declaration) -> list[str]:
    # A file in sections is read by the config-driven build of publications
    # alone, so params of sections that no build reads are refused, not left
    # unread
    source, table = declaration.source, declaration.table
    if source is None:
        return []
    try:
        sections = sections_of(source=source)
    except LayoutError as error:
        return [f"source.params: {error}"]
    pattern = FetchPattern.HTTP_PUBLICATIONS
    if sections is None:
        # A sheet of publications is the one its sections are on, so is not
        # given without them, where a spreadsheet's source names its own
        if source.fetch == pattern and SHEET in source.params:
            msg = (
                f"source.params: params.{SHEET} names the sheet of a workbook a"
                f" file in sections is on, so {pattern} gives it only beside"
                f" params.{SECTIONS}"
            )
            return [msg]
        return []
    if source.fetch != pattern or table is None or declaration.build is not None:
        return [_publications_alone(param=SECTIONS)]
    return _sectioned_table_problems(sections=sections, table=table)


def _publications_alone(*, param: str) -> str:
    # A param of a source of publications that no build but theirs reads
    return (
        f"source.params: params.{param} is read by the config-driven build of"
        f" {FetchPattern.HTTP_PUBLICATIONS} alone, so a source of no table, of one"
        " with a build of its own, or of another pattern, gives none"
    )


def _sectioned_table_problems(*, sections: Sections, table: Table) -> list[str]:
    # Each section is read by the names its header gives, into the columns the
    # table declares, the section's label and each group's period among them
    if not table.header_row or table.quotes_empty_fields:
        msg = (
            f"table: params.{SECTIONS} reads each section by the names its header"
            " gives, so header_row is true, and quotes_empty_fields, which says"
            " how a file of rows quotes its fields, false"
        )
        return [msg]
    read = table.read_names().values()
    missing = [name for name in SECTION_COLUMNS if (name,) not in read]
    if missing:
        msg = (
            f"table: params.{SECTIONS} reads each row's section and period into"
            f" {', '.join(SECTION_COLUMNS)}, so the table declares a column read"
            f" from each by its name alone, as {', '.join(missing)} is not"
        )
        return [msg]
    unread = [
        name
        for name in sections.percentages
        if name not in table.columns or table.columns[name].dtype != DType.F64
    ]
    if unread:
        msg = (
            f"source.params: params.{PERCENTAGES} names {', '.join(unread)}, which"
            " the table does not declare an f64, as a percentage is read"
        )
        return [msg]
    return _marked_table_problems(sections=sections, table=table)


def _marked_table_problems(*, sections: Sections, table: Table) -> list[str]:
    # A group's mark is read into a column of text where the source gives
    # marks, and a mark is not a figure's null too, which would read the text
    # two ways; a table of no marks reads no column of them
    marked = [name for name, read in table.read_names().items() if read == (MARK,)]
    if not sections.marks:
        if marked:
            msg = (
                f"table: {', '.join(marked)} is read from {MARK}, which the reader"
                f" adds where params.{MARKS} says what a group may give in place"
                " of its figures, and the source gives none"
            )
            return [msg]
        return []
    if [table.columns[name].dtype for name in marked] != [DType.STR]:
        msg = (
            f"table: params.{MARKS} reads each group's mark into {MARK}, so the"
            " table declares one column of text read from it by its name alone"
        )
        return [msg]
    nulled = sorted(
        {
            mark
            for column in table.columns.values()
            for mark in sections.marks
            if mark in column.nulls
        }
    )
    if nulled:
        msg = (
            f"source.params: params.{MARKS} names {', '.join(nulled)}, which a"
            " column reads as null too, so the text would be read two ways"
        )
        return [msg]
    return []


def _key_marks_problems(*, declaration: Declaration) -> list[str]:
    # A key's mark is read off by the config-driven build of publications
    # alone, which keeps it in the flag its reader adds, so a source of no
    # such build gives none, and a table of publications reads the flag only
    # where its source says which key's fields may end with which mark
    source, table = declaration.source, declaration.table
    if source is None:
        return []
    try:
        marks = key_marks_of(source=source)
    except LayoutError as error:
        return [f"source.params: {error}"]
    if (
        source.fetch != FetchPattern.HTTP_PUBLICATIONS
        or table is None
        or declaration.build is not None
    ):
        return [] if marks is None else [_publications_alone(param=KEY_MARKS)]
    return _key_marked_problems(marks=marks, table=table)


def _key_marked_problems(*, marks: KeyMarks | None, table: Table) -> list[str]:
    # The mark is read off a key column of text, as a key is what it keeps
    # from matching across files, into one flag the table declares, a bool
    # read from the reader's own name for it alone
    flags = [name for name, read in table.read_names().items() if read == (KEY_MARKED,)]
    if marks is None:
        if flags:
            msg = (
                f"table: {', '.join(flags)} is read from {KEY_MARKED}, which the"
                f" reader adds where params.{KEY_MARKS} names a key column and the"
                " mark its fields may end with, and the source gives none"
            )
            return [msg]
        return []
    column = marks.column
    if column not in table.primary_key or table.columns[column].dtype != DType.STR:
        msg = (
            f"source.params: params.{KEY_MARKS} names {column}, which is no"
            " column of text of the table's primary key, whose fields a mark is"
            " read off"
        )
        return [msg]
    if [table.columns[name].dtype for name in flags] != [DType.BOOL]:
        msg = (
            f"table: params.{KEY_MARKS} keeps the mark in {KEY_MARKED}, true where"
            f" a field of {column} ends with it, so the table declares one bool"
            " read from it by its name alone"
        )
        return [msg]
    return []


def _spreadsheet_problems(*, source: Source, table: Table) -> list[str]:
    # The config-driven build finds the table where the source's layout says,
    # and reads it by the names in its header, as no setting for CSV says
    problems = _layout_problems(source=source)
    if problems:
        return problems
    if not table.header_row or table.quotes_empty_fields:
        msg = (
            f"table: {source.fetch} reads a table by the names in its header, so"
            " header_row is true, and quotes_empty_fields, which is for CSV, false"
        )
        return [msg]
    # The reader adds the period and the value under their own names, so no
    # column is read from a header cell, which names an id column or a period
    read = table.read_names()
    periods = period_columns_of(source=source)
    if periods and any(read.get(name) != (name,) for name in ADDED):
        msg = (
            f"table: params.{PERIOD_COLUMNS} reads each period's column as rows of"
            f" {PERIOD} and {VALUE}, so the table declares both, each read by its"
            " own name alone"
        )
        return [msg]
    return (
        _paired_param_problems(source=source, periods=periods)
        or _period_cell_problems(source=source, table=table)
        or _rolling_period_problems(source=source, table=table)
        or _quarter_cell_problems(source=source, table=table)
        or _unheaded_problems(source=source, table=table)
        or _mark_problems(source=source, table=table)
        or _capped_problems(source=source, table=table)
        or _period_mark_problems(source=source, table=table)
        or _part_year_problems(source=source, table=table)
        or _month_problems(source=source, table=table)
        or _elsewhere_problems(source=source, table=table)
        or _group_problems(source=source, table=table)
        or _sheet_set_problems(source=source, table=table)
    )


def _paired_param_problems(*, source: Source, periods: bool) -> list[str]:
    # The params a source gives only beside another, or never beside it. A
    # unit is given by the header cell of each period column, so a unit given
    # for a table of no period columns is refused, not left unread
    if not periods and PERIOD_UNIT in source.params:
        msg = (
            f"source.params: params.{PERIOD_UNIT} is the unit each period's header"
            " cell gives after it, which a table of period columns alone has, so"
            f" a source gives it only with params.{PERIOD_COLUMNS}"
        )
        return [msg]
    # Counted as the sheet's own rows, which period columns read as a row for
    # each period, so no table that needs both is read until one does
    if periods and KEYLESS_ROWS in source.params:
        msg = (
            f"source.params: params.{KEYLESS_ROWS} counts the sheet's own rows,"
            f" which params.{PERIOD_COLUMNS} reads as a row for each id and"
            " period, so a source gives one or the other"
        )
        return [msg]
    # Every row with no key is passed over as a subtotal, so none is left for
    # the count of those that carry nothing
    if KEYLESS_ROWS in source.params and KEYLESS_SUBTOTALS in source.params:
        msg = (
            f"source.params: params.{KEYLESS_SUBTOTALS} passes over every row"
            f" with an empty cell in its key, those params.{KEYLESS_ROWS} counts"
            " among them, so a source gives one or the other"
        )
        return [msg]
    return []


def _period_cell_problems(*, source: Source, table: Table) -> list[str]:
    # A column of periods whose cells are read as people write them is one the
    # table declares and the sheet holds: a table of period columns gains its
    # period and value, and the columns its reader adds beside them, once the
    # sheet's own rows are read, so none of them is read so, though an id
    # column of periods in such a table is
    column = period_cells_of(source=source)
    if column is None:
        return []
    return _sheet_column_problems(
        source=source,
        table=table,
        param=PERIOD_CELLS,
        column=column,
        why="so none of its cells would be read as a period",
    )


def _rolling_period_problems(*, source: Source, table: Table) -> list[str]:
    # A column of periods of three months running is one the table declares
    # and the sheet holds, as a column of periods written as people write them
    # is, and text, as each is kept as the sheet writes it, a period no
    # time_format reads; and not one whose cells are read as periods of
    # another kind too, which would read each two ways
    column = rolling_periods_of(source=source)
    if column is None:
        return []
    problems = _sheet_column_problems(
        source=source,
        table=table,
        param=ROLLING_PERIODS,
        column=column,
        why="so none of its cells would be read as a period",
    )
    if problems:
        return problems
    if column == period_cells_of(source=source):
        msg = (
            f"source.params: params.{PERIOD_CELLS} and params.{ROLLING_PERIODS}"
            f" both name {column}, whose cells would be read as periods of two"
            " kinds, so a source names a column in one of them"
        )
        return [msg]
    if table.columns[column].dtype != DType.STR:
        msg = (
            f"table: params.{ROLLING_PERIODS} keeps each cell of {column} as the"
            " sheet writes it, a period of three months running, which no"
            ' time_format reads, so the table declares it as dtype = "str"'
        )
        return [msg]
    return []


def _quarter_cell_problems(*, source: Source, table: Table) -> list[str]:
    # A column of quarters is one the table declares and the sheet holds, as a
    # column of periods written as people write them is, and not one whose
    # cells are read as periods of another kind too, which would read each two
    # ways; and dates read as the reader writes each quarter, so each is cast
    # to the date that starts its last month
    quarters = quarter_cells_of(source=source)
    if quarters is None:
        return []
    column = quarters.column
    problems = _sheet_column_problems(
        source=source,
        table=table,
        param=QUARTER_CELLS,
        column=column,
        why="so none of its cells would be read as a quarter",
    )
    if problems:
        return problems
    if column in (period_cells_of(source=source), rolling_periods_of(source=source)):
        msg = (
            f"source.params: params.{QUARTER_CELLS} names {column}, which"
            f" params.{PERIOD_CELLS} or params.{ROLLING_PERIODS} names too, whose"
            " cells would be read as periods of two kinds, so a source names a"
            " column in one of them"
        )
        return [msg]
    declared = table.columns[column]
    if (
        declared.dtype != DType.DATE
        or declared.time_format != QUARTER_FORMAT
        or declared.time_format_in
    ):
        msg = (
            f"table: params.{QUARTER_CELLS} writes each cell of {column} as its"
            f" quarter's last month and its year in full, as {QUARTER_FORMAT}"
            ' writes them, so the table declares it as dtype = "date" and'
            f' time_format = "{QUARTER_FORMAT}" in every key'
        )
        return [msg]
    return []


def _unheaded_problems(*, source: Source, table: Table) -> list[str]:
    # A column whose header cell is blank is read by the name the source gives
    # it, so the name is one the table reads a column by, and the column is
    # not passed over unseen
    names = {name for read in table.read_names().values() for name in read}
    header = layouts_of(source=source)[0].header
    blanks = header_blanks_of(source=source, header=header)
    unread = [each.name for each in blanks.unheaded if each.name not in names]
    if unread:
        msg = (
            f"source.params: params.{UNHEADED_COLUMNS} reads a column by the name"
            f" {unread[0]}, which the table reads no column by, so it would be"
            " passed over unseen"
        )
        return [msg]
    return []


def _mark_problems(*, source: Source, table: Table) -> list[str]:
    # A revision's mark is kept beside the figure it marks, which a table of
    # period columns holds one of a row, so one flag a row tells each figure's
    # mark; a table of several figures a row gives none. The reader adds the
    # flag under its own name, so the table declares it, and no header cell
    # is read into it
    if not revision_marks_of(source=source):
        return []
    if not period_columns_of(source=source):
        msg = (
            f"source.params: params.{REVISION_MARKS} keeps a revision's mark beside"
            f" the {VALUE} a table of period columns reads each period's cell into,"
            " one figure a row, so a source gives it only with"
            f" params.{PERIOD_COLUMNS}"
        )
        return [msg]
    if not _is_flag(table=table, column=MARKED_REVISED):
        msg = (
            f"table: params.{REVISION_MARKS} adds {MARKED_REVISED} beside"
            f" {VALUE}, true where a period's cell marks its figure revised, so the"
            " table declares it, a bool read by its own name alone"
        )
        return [msg]
    return []


def _capped_problems(*, source: Source, table: Table) -> list[str]:
    # A figure past its cap is read as its number in a column the table
    # declares a number outside its key, the cap kept in a flag beside each
    # column, which the reader adds under its own name, so the table declares
    # it, a bool read by that name alone. Not of period columns, whose figures
    # are read into one value, and by a pattern whose fetch reads no param of
    # the layout, as those that find their workbook by its name read every one
    # in their fetch, whose hash a new one would move for every file they
    # fetch, so they take none until a source of theirs needs it
    try:
        columns = capped_figures_of(source=source)
    except LayoutError as error:
        return [f"source.params: {error}"]
    if columns is None:
        return []
    if SPREADSHEET_PATTERNS.get(source.fetch) == LayoutReader.FETCH:
        msg = (
            f"source.params: params.{CAPPED_FIGURES} is read by the build of"
            f" {FetchPattern.HTTP_SPREADSHEET} alone, as {source.fetch} reads the"
            " params of its layout in its fetch, so a source of it gives none"
        )
        return [msg]
    if period_columns_of(source=source):
        msg = (
            f"source.params: params.{CAPPED_FIGURES} names the columns whose"
            f" figures may stand past a cap, where params.{PERIOD_COLUMNS} reads"
            f" every figure into {VALUE}, so a source gives one or the other"
        )
        return [msg]
    return _capped_column_problems(columns=columns, table=table)


def _capped_column_problems(*, columns: Sequence[str], table: Table) -> list[str]:
    # Each column a figure of which may be capped, and the flag beside it
    figures = [
        name
        for name, column in table.columns.items()
        if column.dtype in NUMBER_DTYPES and name not in table.primary_key
    ]
    unread = [name for name in columns if name not in figures]
    if unread or len(set(columns)) != len(columns):
        named = unread[0] if unread else "a column twice"
        msg = (
            f"source.params: params.{CAPPED_FIGURES} names {named}, where each it"
            " names is a column the table declares a number outside its key, once"
        )
        return [msg]
    unflagged = [
        capped_flag(column=name)
        for name in columns
        if not _is_flag(table=table, column=capped_flag(column=name))
    ]
    if unflagged:
        msg = (
            f"table: params.{CAPPED_FIGURES} adds {unflagged[0]} beside the column"
            " it names, true where a figure stands past its cap, so the table"
            " declares it, a bool read by its own name alone"
        )
        return [msg]
    return []


def _period_mark_problems(*, source: Source, table: Table) -> list[str]:
    # A period's mark is kept where the table declares its column, which the
    # reader of its periods adds under the column's own name, a flag a row,
    # so no header cell is read into it. A table of period columns whose id
    # column of periods is read as people write them gives two periods a
    # figure, each of which may be marked, so keeps no mark until one needs it;
    # as does one of quarters beside either
    reading = _periods_param(source=source)
    declared = [mark.column for mark in declared_marks(table=table)]
    if reading is None or not declared:
        return []
    if period_columns_of(source=source) and period_cells_of(source=source) is not None:
        msg = (
            f"table: params.{PERIOD_COLUMNS} and params.{PERIOD_CELLS} give each"
            " figure two periods, its column's and its row's, either of which may"
            f" be marked, so the table keeps no period's mark, as {declared[0]}"
            " would, until one needs it"
        )
        return [msg]
    others = [
        param
        for param, given in (
            (PERIOD_COLUMNS, period_columns_of(source=source)),
            (PERIOD_CELLS, period_cells_of(source=source) is not None),
        )
        if given
    ]
    if others and quarter_cells_of(source=source) is not None:
        msg = (
            f"table: params.{others[0]} and params.{QUARTER_CELLS} give each figure"
            " two periods, either of which may be marked, so the table keeps no"
            f" period's mark, as {declared[0]} would, until one needs it"
        )
        return [msg]
    unread = [column for column in declared if not _is_flag(table=table, column=column)]
    if unread:
        msg = (
            f"table: params.{reading} adds {unread[0]}, true for each figure of"
            " a period whose cell or header gives its mark where the table"
            " declares it, so the table declares it a bool read by its own name"
            " alone"
        )
        return [msg]
    return []


def _part_year_problems(*, source: Source, table: Table) -> list[str]:
    # A period whose header says it covers part of its year only is kept where
    # the table declares the flag, which the reader of its period columns adds
    # under its own name, the last quarter beside it, so the table declares
    # both, read by those names alone, so no header cell is read into either,
    # and keys by neither, as a part year is the period it names, which a
    # later release gives whole. A table of no period columns reads a column
    # of either name from its sheet, as any column
    declared = [column for column in PART_YEAR_COLUMNS if column in table.columns]
    if not (declared and period_columns_of(source=source)):
        return []
    if (
        not _is_flag(table=table, column=PART_YEAR)
        or not _is_added(table=table, column=LAST_QUARTER, dtype=DType.I64)
        or any(column in table.primary_key for column in declared)
    ):
        msg = (
            f"table: params.{PERIOD_COLUMNS} reads a period whose header says it"
            " covers part of its year only, as 2026 (Q1 - Q3 only), as its year,"
            f" adding {PART_YEAR}, true where it does, and {LAST_QUARTER}, the"
            " last quarter it covers, where the table declares either, so the"
            " table declares both, a bool and an i64, each read by its own name"
            " alone, and keys by neither, as a part year is the period it names"
        )
        return [msg]
    return []


def _is_flag(*, table: Table, column: str) -> bool:
    # Declared as the reader adds it: a bool, read by its own name alone
    return _is_added(table=table, column=column, dtype=DType.BOOL)


def _is_added(*, table: Table, column: str, dtype: DType) -> bool:
    # Declared as a reader adds it: of its dtype, read by its own name alone
    declared = table.columns.get(column)
    return (
        declared is not None
        and declared.dtype == dtype
        and table.read_names()[column] == (column,)
    )


def _periods_param(*, source: Source) -> str | None:
    # The param whose reader reads the table's periods, and adds the columns
    # of their marks, if any
    if period_columns_of(source=source):
        return PERIOD_COLUMNS
    if period_cells_of(source=source) is not None:
        return PERIOD_CELLS
    if quarter_cells_of(source=source) is not None:
        return QUARTER_CELLS
    return None


def _month_problems(*, source: Source, table: Table) -> list[str]:
    # A period of a second kind is read as its year, the reader adding its
    # month and whether it is of that kind, each under its own name, so the
    # table declares both, read by those names alone, so no header cell is
    # read into either, and keys by the second, as a period of each kind may
    # name one year
    if month_periods_of(source=source) is None:
        return []
    month, named = table.columns.get(PERIOD_MONTH), table.columns.get(MONTH_NAMED)
    read = table.read_names()
    if (
        month is None
        or named is None
        or month.dtype != DType.STR
        or named.dtype != DType.BOOL
        or read[PERIOD_MONTH] != (PERIOD_MONTH,)
        or read[MONTH_NAMED] != (MONTH_NAMED,)
        or MONTH_NAMED not in table.primary_key
    ):
        msg = (
            f"table: params.{MONTH_PERIODS} reads each period of a second kind as"
            f" its year, adding {PERIOD_MONTH}, its month as its header writes it,"
            f" and {MONTH_NAMED}, true where it is of that kind, so the table"
            " declares both, a str and a bool, each read by its own name alone,"
            f" and keys by {MONTH_NAMED}, as a period of each kind may name one"
            " year"
        )
        return [msg]
    return []


def _elsewhere_problems(*, source: Source, table: Table) -> list[str]:
    # The rows another declaration reads are told by a column the table
    # declares and the sheet holds: a table of period columns gains its period
    # and value, the columns of a period's marks, of a part year and the month
    # and kind of a period of a second kind where it reads them, and a table
    # of group rows the name of each row's group, once the sheet's own rows
    # are read, so none of them tells one.
    # The column maps the labels the table reads, so a row of a label a
    # release adds, which neither declaration names, fails the build rather
    # than being read unseen; and a label its map reads is this table's, so
    # is no other's
    elsewhere = rows_elsewhere_of(source=source)
    if elsewhere is None:
        return []
    problems = _sheet_column_problems(
        source=source,
        table=table,
        param=ROWS_ELSEWHERE_BY,
        column=elsewhere.column,
        why="so it tells none of them",
    )
    if problems:
        return problems
    codes = table.columns[elsewhere.column].map
    if codes is None:
        msg = (
            f"source.params: params.{ROWS_ELSEWHERE_BY} names {elsewhere.column},"
            " which has no map of the labels the table reads, so a row of a label"
            " a release adds would be read unseen rather than fail the build"
        )
        return [msg]
    mapped = [label for label in elsewhere.labels if label in codes]
    if mapped:
        msg = (
            f"source.params: params.{ROWS_ELSEWHERE} names {parted(texts=mapped)},"
            f" which the map of {elsewhere.column} reads, so its rows are this"
            " table's, not another declaration's"
        )
        return [msg]
    return []


def _group_problems(*, source: Source, table: Table) -> list[str]:
    # Each row is read with the name of the group row at or above it, which
    # the reader adds under its own name, so the table declares it, text read
    # by that name alone, so no header cell is read into it. The group rows
    # are told, and their groups named, by columns the table declares and the
    # sheet holds, so by none a reader adds; and the column that tells them
    # maps the labels the table reads, so a group row a release adds, which
    # the source does not name, fails the build rather than being read unseen
    # as a row of the group above it
    groups = group_rows_of(source=source)
    if groups is None:
        return []
    name = table.columns.get(GROUP_NAME)
    if (
        name is None
        or name.dtype != DType.STR
        or table.read_names()[GROUP_NAME] != (GROUP_NAME,)
    ):
        msg = (
            f"table: params.{GROUP_ROWS} reads each row with the name of the group"
            f" row at or above it, adding {GROUP_NAME}, so the table declares it,"
            " a str read by its own name alone"
        )
        return [msg]
    problems = [
        problem
        for param, column, why in (
            (GROUP_ROWS_BY, groups.column, "so it tells none of the group rows"),
            (GROUP_NAMED_BY, groups.named_by, "so it names none of their groups"),
        )
        for problem in _sheet_column_problems(
            source=source, table=table, param=param, column=column, why=why
        )
    ]
    if problems:
        return problems
    codes = table.columns[groups.column].map
    if codes is None:
        msg = (
            f"source.params: params.{GROUP_ROWS_BY} names {groups.column}, which"
            " has no map of the labels the table reads, so a group row a release"
            " adds would be read unseen as a row of the group above it rather"
            " than fail the build"
        )
        return [msg]
    # A row a group leads is one the table reads, or one another declaration
    # reads, which the table passes over by its label
    elsewhere = rows_elsewhere_of(source=source)
    passed = (
        set(elsewhere.labels)
        if elsewhere is not None and elsewhere.column == groups.column
        else set()
    )
    led = {label for rows in (groups.members or {}).values() for label in rows}
    unread = sorted(led - set(codes) - passed)
    if unread:
        msg = (
            f"source.params: params.{GROUP_MEMBERS} gives {parted(texts=unread)},"
            f" which the map of {groups.column} does not read, nor another"
            " declaration, so no row of it would build"
        )
        return [msg]
    return []


def _sheet_set_problems(*, source: Source, table: Table) -> list[str]:
    # Each row is read with its sheet's name, which the reader adds under the
    # name the source gives, so the table declares it, text read by that name
    # alone, and keys by it, as rows of two sheets may share every other key;
    # and it is none another reader adds, which would be read into it
    sheets = sheet_set_of(source=source)
    if sheets is None:
        return []
    column = sheets.keyed_by
    adding = _adding_param(source=source, column=column)
    if adding is not None:
        added = _added_by(param=SHEETS_KEYED_BY, column=column, adding=adding)
        return [f"{added}, so it would hold both"]
    declared = table.columns.get(column)
    if (
        declared is None
        or declared.dtype != DType.STR
        or table.read_names()[column] != (column,)
        or column not in table.primary_key
    ):
        msg = (
            f"table: params.{SHEETS_KEYED_BY} reads each row with its sheet's"
            f" name, adding {column}, so the table declares it, a str read by its"
            " own name alone, and keys by it, as rows of two sheets may share"
            " every other key"
        )
        return [msg]
    return _above_problems(source=source)


def _above_problems(*, source: Source) -> list[str]:
    # A row read by the row above it, as a group row's is, or a period of
    # three months running or a quarter judged by the last, would be read, on
    # a sheet's first row, by the last of the sheet before, so none is read
    # across sheets until a table needs it
    if group_rows_of(source=source) is not None:
        return [_read_by_the_row_above(param=GROUP_ROWS)]
    if rolling_periods_of(source=source) is not None:
        return [_read_by_the_row_above(param=ROLLING_PERIODS)]
    if quarter_cells_of(source=source) is not None:
        return [_read_by_the_row_above(param=QUARTER_CELLS)]
    return []


def _read_by_the_row_above(*, param: str) -> str:
    # How a refusal says a param that reads a row by the row above it is not
    # read across sheets
    return (
        f"source.params: params.{param} reads each row by the row above it,"
        " which, in a table read across sheets, may be the last of the sheet"
        f" before, so a source gives it only without params.{SHEETS}"
    )


def _sheet_column_problems(
    *, source: Source, table: Table, param: str, column: str, why: str
) -> list[str]:
    # A column a param names that is read from the sheet's own rows is one the
    # table declares, and none a reader adds once they are read; why says what
    # would come of one that is
    if column not in table.columns:
        msg = (
            f"source.params: params.{param} names {column}, which the table does"
            " not declare"
        )
        return [msg]
    adding = _adding_param(source=source, column=column) or _sheets_adding(
        source=source, column=column
    )
    if adding is not None:
        added = _added_by(param=param, column=column, adding=adding)
        return [f"{added}, {why}"]
    return []


def _adding_param(*, source: Source, column: str) -> str | None:
    # The param whose reader adds a column of this name once the sheet's own
    # rows are read, if any
    if period_columns_of(source=source) and column in (*ADDED, *PART_YEAR_COLUMNS):
        return PERIOD_COLUMNS
    if column in MARK_COLUMNS:
        return _periods_param(source=source)
    if month_periods_of(source=source) is not None and column in MONTH_ADDED:
        return MONTH_PERIODS
    if group_rows_of(source=source) is not None and column == GROUP_NAME:
        return GROUP_ROWS
    return None


def _sheets_adding(*, source: Source, column: str) -> str | None:
    # The param that adds a column of this name as each sheet of a table read
    # across sheets is read, if it does
    sheets = sheet_set_of(source=source)
    return SHEETS_KEYED_BY if sheets is not None and column == sheets.keyed_by else None


def _added_by(*, param: str, column: str, adding: str) -> str:
    # How a refusal says a param names a column another param's reader adds
    return (
        f"source.params: params.{param} names {column}, which params.{adding}"
        " adds once the sheet's own rows are read"
    )


def _unquoted_header_problems(*, source: Source, table: Table) -> list[str]:
    # Its build checks the header row its members have, and reads an empty
    # field left unquoted as the null it is
    if table.header_row and not table.quotes_empty_fields:
        return []
    msg = (
        f"table: {source.fetch} reads a header row as written, and fields that"
        " leave an empty one unquoted, so header_row is true and"
        " quotes_empty_fields false"
    )
    return [msg]


def _layout_problems(*, source: Source) -> list[str]:
    try:
        layouts = layouts_of(source=source)
        header_blanks_of(source=source, header=layouts[0].header)
        period_columns_of(source=source)
        period_unit_of(source=source)
        period_cells_of(source=source)
        rolling_periods_of(source=source)
        quarter_cells_of(source=source)
        keyless_rows_of(source=source)
        keyless_subtotals_of(source=source)
        after_periods_of(source=source)
        before_periods_of(source=source)
        month_periods_of(source=source)
        figure_commas_of(source=source)
        revision_marks_of(source=source)
        rows_elsewhere_of(source=source)
        group_rows_of(source=source)
    except LayoutError as error:
        return [f"source.params: {error}"]
    return []

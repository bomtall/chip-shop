from enum import StrEnum, auto
from typing import TYPE_CHECKING

from fryer.core.sheet_layout import LayoutError, layout_of

if TYPE_CHECKING:
    from fryer.core.declaration import Declaration, Source, Table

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
    # One workbook, XLSX or ODS, from whose sheet the build reads the table
    # its source says is there
    HTTP_SPREADSHEET = auto()
    # One workbook an ONS dataset's page links to, found through the page each
    # time, as each release names its file anew, and read as http_spreadsheet's
    ONS_DATASET = auto()


# The patterns that fetch features, a shape and its properties each, so the
# config-driven build of their tables reads a shape into a geometry column
FEATURE_PATTERNS = frozenset({FetchPattern.ARCGIS_PAGED})
# The patterns whose build reads a table from a workbook's sheet, where its
# source's layout says. Each is for a table, so its source says where the
# table is whether or not one is declared, as a fetch that finds its file by
# its name refuses a source that does not: a workbook kept as bytes alone is
# http_file's, which fetches, asks after and judges it as http_spreadsheet does
SPREADSHEET_PATTERNS = frozenset(
    {FetchPattern.HTTP_SPREADSHEET, FetchPattern.ONS_DATASET}
)


def pattern_problems(*, declaration: Declaration) -> list[str]:
    # The config-driven build reads a shape from each feature a feature pattern
    # fetches, and text from any other, so a table that does not fit its
    # pattern is refused as it loads, not when it builds after its fetch has run
    source, table = declaration.source, declaration.table
    if source is None:
        return []
    if table is None or declaration.build is not None:
        # No table is read, but a spreadsheet pattern's source still says where
        spreadsheet = source.fetch in SPREADSHEET_PATTERNS
        return _layout_problems(source=source) if spreadsheet else []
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
    return []


def _layout_problems(*, source: Source) -> list[str]:
    try:
        layout_of(source=source)
    except LayoutError as error:
        return [f"source.params: {error}"]
    return []

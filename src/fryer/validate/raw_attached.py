from typing import TYPE_CHECKING, Protocol

from fryer.core.fetch_pattern import FetchPattern
from fryer.core.publications import file_fields, publication_of
from fryer.core.sections import sections_of, sheet_of
from fryer.core.sheet_set import layouts_of
from fryer.core.written_header import written_header
from fryer.core.zip_members import members_of, positional_names
from fryer.validate.raw_checks import (
    RawFieldCount,
    RawNotEmpty,
    RawNotHtml,
    RawSizeChange,
)
from fryer.validate.raw_workbook import RawWorkbook
from fryer.validate.raw_zip import RawZipFieldCount, RawZipMembers

if TYPE_CHECKING:
    from collections.abc import Mapping

    from fryer.core.declaration import Declaration, Key, Source, Table
    from fryer.validate.raw import RawValidator


class RawValidatorsError(Exception):
    pass


def raw_validators(*, declaration: Declaration, key: Key) -> tuple[RawValidator, ...]:
    """Every validator a key of a source's raw file is judged by."""
    source = declaration.source
    if source is None:
        msg = f"{declaration.name} fetches nothing, so has no raw file to judge"
        raise RawValidatorsError(msg)
    every = (
        RawNotEmpty(),
        RawSizeChange(max_shrink=source.max_shrink),
    )
    if source.fetch not in FetchPattern:
        # A pattern the runner has not got: what it fetches is unknown
        return every
    table = declaration.table
    return (
        *every,
        *RAW_CHECKS[FetchPattern(source.fetch)](
            source=source,
            key=key,
            # Bytes that a build of its own reads, or that nothing reads as a
            # table, have no shape declared to judge
            table=None if declaration.build is not None else table,
        ),
    )


class RawChecks(Protocol):
    # What a pattern's raw is judged by beyond its size, given the table the
    # config-driven build reads it into, or None where nothing does
    def __call__(
        self, *, source: Source, key: Key, table: Table | None
    ) -> tuple[RawValidator, ...]: ...


def _file(*, source: Source, key: Key, table: Table | None) -> tuple[RawValidator, ...]:
    del source
    if table is None:
        return ()
    # The config-driven build reads the file as CSV, a field for each declared
    # column the key's file has, so an error page or a row of another width
    # would not build
    return (
        RawNotHtml(),
        RawFieldCount(fields=len(table.source_names_in(key=key))),
    )


def _publication(
    *, source: Source, key: Key, table: Table | None
) -> tuple[RawValidator, ...]:
    if table is None:
        return ()
    # Read as http_file's is, a field for each declared column the key's file
    # has, but for those the reader adds; or in sections, a group of columns a
    # period, as many as the file has, so the width of its first row is every
    # row's; or in sections on a workbook's sheet, named for the key's quarter
    # where its name says so, so another kind of file, or a workbook without
    # the sheet, would not build
    sections = sections_of(source=source)
    if sections is None:
        fields = len(file_fields(table=table, key=key))
        return (RawNotHtml(), RawFieldCount(fields=fields))
    sheet = sheet_of(sections=sections, first_day=publication_of(key=key).first_day)
    if sheet is not None:
        return (RawNotHtml(), RawWorkbook(sheet=sheet))
    return (RawNotHtml(), RawFieldCount(fields=None))


def _zip(*, source: Source, key: Key, table: Table | None) -> tuple[RawValidator, ...]:
    # Whatever reads it, a zip is judged whole, by the members its key names
    members = members_of(source=source, key=key)
    whole = (RawNotHtml(), RawZipMembers(members=members))
    if table is None:
        return whole
    # The config-driven build reads each member by its header row, or by
    # position as the declared columns where it has none
    fields = None if table.header_row else len(positional_names(table=table, key=key))
    return (*whole, RawZipFieldCount(members=members, fields=fields, header=None))


def _unquoted_header_zip(
    *, source: Source, key: Key, table: Table | None
) -> tuple[RawValidator, ...]:
    # Judged whole as any zip is
    whole = _zip(source=source, key=key, table=None)
    if table is None:
        return whole
    # The build checks each member's first line as written against the
    # declared names joined by commas, then reads its rows by position as them
    names = positional_names(table=table, key=key)
    counted = RawZipFieldCount(
        members=members_of(source=source, key=key),
        fields=len(names),
        header=written_header(names=names),
    )
    return (*whole, counted)


def _series(
    *, source: Source, key: Key, table: Table | None
) -> tuple[RawValidator, ...]:
    del source, key
    if table is None:
        return ()
    # The config-driven build reads the file as CSV of a column per series, as
    # many as the release has, so the width of its first row is every row's
    return (RawNotHtml(), RawFieldCount(fields=None))


def _workbook(
    *, source: Source, key: Key, table: Table | None
) -> tuple[RawValidator, ...]:
    del key
    if table is None:
        return ()
    # The config-driven build reads the table from one sheet of an XLSX, ODS
    # or XLS workbook, or from each of several, so an error page, another kind
    # of file or a workbook without a sheet it reads would not build
    return (
        RawNotHtml(),
        *(RawWorkbook(sheet=layout.sheet) for layout in layouts_of(source=source)),
    )


def _pages(
    *, source: Source, key: Key, table: Table | None
) -> tuple[RawValidator, ...]:
    del source, key
    # Pages of JSON, whose shape the fetch checked as it kept them
    return () if table is None else (RawNotHtml(),)


# One for every pattern the runner has, as fryer.run.patterns has its fetch,
# probe and build, so a new pattern is judged as it is read, not by size alone
RAW_CHECKS: Mapping[FetchPattern, RawChecks] = {
    FetchPattern.HTTP_FILE: _file,
    FetchPattern.HTTP_ZIP: _zip,
    FetchPattern.ARCGIS_PAGED: _pages,
    FetchPattern.WORLD_BANK_PAGED: _pages,
    FetchPattern.ONS_TIME_SERIES: _series,
    FetchPattern.GHO_ODATA: _pages,
    # The file a page attaches, read as http_file's is
    FetchPattern.GOVUK_ATTACHMENT: _file,
    # A zip read as http_zip's are, before its group rows are carried
    FetchPattern.SDMX_GROUPED_ZIP: _zip,
    FetchPattern.UKHSA_PAGED: _pages,
    FetchPattern.HTTP_SPREADSHEET: _workbook,
    # The workbook a page links to, read as http_spreadsheet's is
    FetchPattern.ONS_DATASET: _workbook,
    # The workbook a page attaches, read as http_spreadsheet's is
    FetchPattern.GOVUK_SPREADSHEET: _workbook,
    FetchPattern.UNQUOTED_HEADER_ZIP: _unquoted_header_zip,
    FetchPattern.HTTP_PUBLICATIONS: _publication,
    # The newest month's file, read as http_file's is
    FetchPattern.NEWEST_MONTH_FILE: _file,
}

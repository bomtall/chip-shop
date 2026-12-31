from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from fryer.clean.configured import build_configured
from fryer.clean.configured_features import build_features
from fryer.clean.configured_gho import build_gho
from fryer.clean.configured_publications import build_publications
from fryer.clean.configured_spreadsheet import build_spreadsheet
from fryer.clean.configured_time_series import build_time_series
from fryer.clean.configured_ukhsa import build_ukhsa
from fryer.clean.configured_world_bank import build_world_bank
from fryer.clean.sdmx_grouped import build_sdmx_grouped
from fryer.clean.unquoted_header import build_unquoted_header
from fryer.clean.zipped import build_zipped
from fryer.core.fetch_pattern import FetchPattern
from fryer.fetch import (
    arcgis_paged,
    gho_odata,
    govuk_attachment,
    govuk_spreadsheet,
    http_file,
    http_zip,
    newest_month_file,
    ons_dataset,
    ukhsa_paged,
    world_bank_paged,
)

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    import polars as pl

    from fryer.clean.raw_key import RawKey
    from fryer.core.declaration import Source, Table
    from fryer.fetch.client import HttpClient
    from fryer.fetch.located import Located
    from fryer.fetch.probed import Probed
    from fryer.store.fetch_record import Download


class Fetch(Protocol):
    def __call__(
        self, *, client: HttpClient, source: Source, located: Located, into: Path
    ) -> Download: ...


class Probe(Protocol):
    def __call__(
        self, *, client: HttpClient, source: Source, located: Located
    ) -> Probed: ...


class Build(Protocol):
    def __call__(self, *, table: Table, raw: RawKey) -> pl.LazyFrame: ...


@dataclass(frozen=True, kw_only=True)
class Pattern:
    # How a source of one pattern is fetched, asked cheaply whether what it
    # offers changed, and read by the config-driven build. The fetch and the
    # build are each named by the function the runner calls, so the code hash
    # of each follows that code
    fetch: Fetch
    probe: Probe
    build: Build


PATTERNS: Mapping[FetchPattern, Pattern] = {
    # One file of text, read by its header row or by position, asked after
    # with a HEAD
    FetchPattern.HTTP_FILE: Pattern(
        fetch=http_file.fetch, probe=http_file.probe, build=build_configured
    ),
    # One zip, kept whole, read by the members a key names. It is one file
    # where the key's file is, as for http_file, so it is asked after alike
    FetchPattern.HTTP_ZIP: Pattern(
        fetch=http_zip.fetch, probe=http_file.probe, build=build_zipped
    ),
    # Pages of GeoJSON features, a shape and its properties each, asked after
    # by the count that starts a fetch
    FetchPattern.ARCGIS_PAGED: Pattern(
        fetch=arcgis_paged.fetch, probe=arcgis_paged.probe, build=build_features
    ),
    # Pages of JSON records, each of an economy and a year, asked after by the
    # day their source was last updated, which the first page says
    FetchPattern.WORLD_BANK_PAGED: Pattern(
        fetch=world_bank_paged.fetch,
        probe=world_bank_paged.probe,
        build=build_world_bank,
    ),
    # One file, fetched and asked after as for http_file, whose columns are
    # series, read as a row per value
    FetchPattern.ONS_TIME_SERIES: Pattern(
        fetch=http_file.fetch, probe=http_file.probe, build=build_time_series
    ),
    # One answer of JSON records, each of a place, a year and the breakdown it
    # is by, asked after by the newest time a record is dated
    FetchPattern.GHO_ODATA: Pattern(
        fetch=gho_odata.fetch, probe=gho_odata.probe, build=build_gho
    ),
    # One file of text a page attaches, found through the page, asked after by
    # the url and size the page gives it, and read as http_file's is
    FetchPattern.GOVUK_ATTACHMENT: Pattern(
        fetch=govuk_attachment.fetch,
        probe=govuk_attachment.probe,
        build=build_configured,
    ),
    # One zip, fetched and asked after as for http_zip, whose rows are a group
    # of series's as well as each observation's
    FetchPattern.SDMX_GROUPED_ZIP: Pattern(
        fetch=http_zip.fetch, probe=http_file.probe, build=build_sdmx_grouped
    ),
    # Pages of JSON records, each of a metric's week, which say nothing of when
    # they were revised, so a probe asks nothing and a run fetches them again
    FetchPattern.UKHSA_PAGED: Pattern(
        fetch=ukhsa_paged.fetch, probe=ukhsa_paged.probe, build=build_ukhsa
    ),
    # One file, fetched and asked after as for http_file, a workbook whose
    # table is read from the sheet and header cell its source names
    FetchPattern.HTTP_SPREADSHEET: Pattern(
        fetch=http_file.fetch, probe=http_file.probe, build=build_spreadsheet
    ),
    # One workbook an ONS dataset's page links to, found through the page,
    # asked after by the url the page gives it and the ETag a HEAD of it gives,
    # and read as http_spreadsheet's is
    FetchPattern.ONS_DATASET: Pattern(
        fetch=ons_dataset.fetch, probe=ons_dataset.probe, build=build_spreadsheet
    ),
    # One workbook a page attaches, found and asked after as for
    # govuk_attachment, and read as http_spreadsheet's is
    FetchPattern.GOVUK_SPREADSHEET: Pattern(
        fetch=govuk_spreadsheet.fetch,
        probe=govuk_spreadsheet.probe,
        build=build_spreadsheet,
    ),
    # One zip, fetched and asked after as for http_zip, whose members' header
    # is checked as written and whose rows are read by position
    FetchPattern.UNQUOTED_HEADER_ZIP: Pattern(
        fetch=http_zip.fetch, probe=http_file.probe, build=build_unquoted_header
    ),
    # One file, fetched and asked after as for http_file, one publication of a
    # period, read as http_file's is with what its key says of it
    FetchPattern.HTTP_PUBLICATIONS: Pattern(
        fetch=http_file.fetch, probe=http_file.probe, build=build_publications
    ),
    # One file of text, the newest of those named for a month, found and
    # asked after by a HEAD of each month's name back from the clock's, and
    # read as http_file's is
    FetchPattern.NEWEST_MONTH_FILE: Pattern(
        fetch=newest_month_file.fetch,
        probe=newest_month_file.probe,
        build=build_configured,
    ),
}

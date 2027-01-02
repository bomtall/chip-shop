from typing import TYPE_CHECKING

from fryer.fetch.govuk_attachment import fetch_attached, probe_attached
from fryer.fetch.named_file import WantedOfferedTable, wanted_of

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import Source
    from fryer.fetch.client import HttpClient
    from fryer.fetch.located import Located
    from fryer.fetch.probed import Probed
    from fryer.store.fetch_record import Download


def fetch(
    *, client: HttpClient, source: Source, located: Located, into: Path
) -> Download:
    # The workbook the page attaches now, found and kept as govuk_attachment's
    # file is. Its params say where in it the build finds the table too, so a
    # source that leaves the layout out asks nothing of the page
    return fetch_attached(
        client=client,
        source=source,
        located=located,
        wanted=wanted_of(source=source, model=WantedOfferedTable),
        into=into,
    )


def probe(*, client: HttpClient, source: Source, located: Located) -> Probed:
    # The page alone, as for govuk_attachment
    return probe_attached(
        client=client,
        source=source,
        located=located,
        wanted=wanted_of(source=source, model=WantedOfferedTable),
    )

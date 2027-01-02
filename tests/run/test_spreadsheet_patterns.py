from typing import TYPE_CHECKING

import pytest

from fryer.clean.configured_spreadsheet import build_spreadsheet
from fryer.core.declaration import Source
from fryer.core.fetch_pattern import SPREADSHEET_PATTERNS, LayoutReader
from fryer.fetch.client import HttpClient
from fryer.fetch.errors import FetchError
from fryer.fetch.policy import POLITE
from fryer.run.patterns import PATTERNS
from tests.clean.visits import MEDIA_TYPES
from tests.fetch.local import Routes, at, mock_transport, sleeper

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.fetch_pattern import FetchPattern

# Every param a workbook found by its name is sought by, but its layout
PARAMS = {
    "media_type": MEDIA_TYPES["xlsx"],
    "filename_prefix": "visits",
    "filename_suffix": ".xlsx",
}


def test_every_pattern_a_spreadsheet_build_reads_says_what_reads_its_layout() -> None:
    # So a pattern added to fryer.run.patterns with that build has its layout
    # checked as its declarations load, not first at its build
    assert set(SPREADSHEET_PATTERNS) == {
        pattern for pattern, each in PATTERNS.items() if each.build is build_spreadsheet
    }


@pytest.mark.parametrize(("pattern", "reader"), SPREADSHEET_PATTERNS.items())
def test_each_spreadsheet_pattern_says_whether_its_fetch_reads_the_layout(
    tmp_path: Path, pattern: FetchPattern, reader: LayoutReader
) -> None:
    # What a source without its layout may load as is said in fryer.core, so
    # it is held here to what each fetch does: one that reads the layout
    # refuses such a source before it asks anything, and one that does not
    # asks for the file, which no host here holds
    source = Source(
        fetch=pattern,
        url="https://data.example.org/visits",
        hosts=("data.example.org",),
        terms="Synthetic test data",
        params=PARAMS,
    )
    routes = Routes(replies={})
    sleep = sleeper()

    with (
        HttpClient(
            transport=mock_transport(routes=routes),
            policy=POLITE,
            clock=sleep.clock,
            sleep=sleep,
        ) as client,
        pytest.raises(FetchError) as raised,
    ):
        PATTERNS[pattern].fetch(
            client=client,
            source=source,
            located=at(source=source, key="all"),
            into=tmp_path,
        )

    reads = reader == LayoutReader.FETCH
    assert ("params.filename_suffix and params.header" in str(raised.value)) == reads
    assert (routes.seen == []) == reads

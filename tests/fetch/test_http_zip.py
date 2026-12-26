from typing import TYPE_CHECKING

import pytest

from fryer.core.load import load_declaration
from fryer.fetch import http_zip
from fryer.fetch.client import HttpClient
from fryer.fetch.errors import FetchError
from fryer.fetch.policy import POLITE
from tests.core.declarations import DATASETS
from tests.core.zips import ROWS, STREET, deflated
from tests.fetch.local import Reply, Routes, at, mock_transport, sleeper

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import Source
    from fryer.store.fetch_record import Download

ARCHIVE = deflated(members={STREET: ROWS})
PAGE = "https://data.police.uk/data/archive/2024-05.zip"
BUCKET = "https://policeuk-data.s3.amazonaws.com/archive/2024-05.zip"
ERROR_PAGE = b"<html><body>Not found</body></html>"


def _police() -> Source:
    declared = load_declaration(path=DATASETS / "police.street_crime.toml").source
    assert declared is not None
    return declared


def _fetch(*, routes: Routes, source: Source, into: Path) -> Download:
    sleep = sleeper()
    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return http_zip.fetch(
            client=client,
            source=source,
            located=at(source=source, key="2024-05"),
            into=into,
        )


def _moved(*, reply: Reply) -> Routes:
    # As the real source answered on 2026-12-22: the page's url moves to the
    # bucket, which serves the zip
    return Routes(
        replies={
            PAGE: [Reply(status=302, headers={"location": BUCKET})],
            BUCKET: [reply],
        }
    )


@pytest.mark.parametrize(
    "served_as",
    ["application/zip", "binary/octet-stream", "application/octet-stream"],
)
def test_police_crime_is_fetched_from_the_bucket_as_a_zip(
    served_as: str, tmp_path: Path
) -> None:
    # The bucket serves older archives as binary/octet-stream, newer ones as zips
    routes = _moved(
        reply=Reply(status=200, headers={"content-type": served_as}, body=ARCHIVE)
    )

    download = _fetch(routes=routes, source=_police(), into=tmp_path)

    assert (download.url, download.final_url) == (PAGE, BUCKET)
    assert download.path.read_bytes() == ARCHIVE


def test_an_error_page_is_never_stored(tmp_path: Path) -> None:
    routes = _moved(
        reply=Reply(status=200, headers={"content-type": "text/html"}, body=ERROR_PAGE)
    )

    with pytest.raises(FetchError) as raised:
        _fetch(routes=routes, source=_police(), into=tmp_path)

    assert "served text/html, not application/octet-stream or" in str(raised.value)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    ("update", "problem"),
    [
        pytest.param(
            {"params": {"member_suffix": "-street.csv"}},
            "http_zip needs params.member_prefix and params.member_suffix",
            id="no members",
        ),
    ],
)
def test_a_source_without_what_http_zip_reads_is_refused_before_fetching(
    update: dict[str, object], problem: str, tmp_path: Path
) -> None:
    routes = Routes(replies={})

    with pytest.raises(FetchError) as raised:
        _fetch(routes=routes, source=_police().model_copy(update=update), into=tmp_path)

    assert problem in str(raised.value)
    assert routes.seen == []

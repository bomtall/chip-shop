import json
from typing import TYPE_CHECKING

import httpx
import pytest

from fryer.core.fetch_pattern import FetchPattern
from fryer.fetch import ukhsa_paged
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from tests.examples.golden import (
    ASSETS,
    build,
    collected,
    declaration,
    declared_source,
    declared_table,
    every_key,
    fixtures,
    read_golden,
)
from tests.fetch.local import at, sleeper

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

SERIES = [
    asset
    for asset in ASSETS
    if (source := declaration(asset=asset).source) is not None
    and source.fetch == FetchPattern.UKHSA_PAGED
]
HOSPITAL = "ukhsa.flu_hospital_admission_rate_weekly"
# Each metric's one key, its name
KEYS = [(asset, key) for asset in SERIES for key in fixtures(asset=asset)]
# No area's GSS code is in E99, so no fixture record can be of a real one
FAKE_CODE = "E99"
FAKE_NAME = "Synthetic "
# What a page says, in the order the API says it
MEMBERS = ["count", "next", "previous", "results"]


def _page(*, asset: str, key: str) -> dict[str, object]:
    return json.loads(fixtures(asset=asset)[key].read_bytes())


def _records(*, page: dict[str, object]) -> list[dict[str, object]]:
    records = page["results"]
    assert isinstance(records, list)
    return records


def _built(*, tmp_path: Path, asset: str, key: str, pages: Sequence[object]) -> str:
    path = tmp_path / f"{key}.ndjson"
    path.write_text(
        "".join(json.dumps(page, separators=(",", ":")) + "\n" for page in pages),
        encoding="utf-8",
    )
    return build(asset=asset, key=key, raw=path, location=tmp_path / "store")


def test_the_three_flu_series_are_read_alike() -> None:
    assert SERIES == [
        "ukhsa.flu_hospital_admission_rate_weekly",
        "ukhsa.flu_icu_hdu_admission_rate_weekly",
        "ukhsa.flu_test_positivity_weekly",
    ]


def test_each_declares_the_same_source_and_table_but_for_its_bounds() -> None:
    # A copy in each declaration, as a declaration cannot leave its columns to
    # its pattern; so a change to one is made to every one. A metric's key is
    # its name, so the source is the same for each
    tables = {
        asset: declared_table(asset=asset).model_dump(
            exclude={"columns": {"__all__": {"bounds"}}}
        )
        for asset in SERIES
    }
    sources = {asset: declared_source(asset=asset) for asset in SERIES}

    assert all(table == tables[HOSPITAL] for table in tables.values())
    assert all(source == sources[HOSPITAL] for source in sources.values())


@pytest.mark.parametrize("asset", SERIES)
def test_the_fixture_has_no_real_rows(asset: str) -> None:
    records = every_key(asset=asset)

    assert all(code.startswith(FAKE_CODE) for code in records["geography_code"])
    assert all(name.startswith(FAKE_NAME) for name in records["geography"])


@pytest.mark.parametrize(("asset", "key"), KEYS)
def test_the_fixture_is_written_as_the_api_writes_it(asset: str, key: str) -> None:
    # One page, as a fetch of so few records keeps it, with nothing between
    # its parts, as the real pages were
    text = fixtures(asset=asset)[key].read_text(encoding="utf-8")
    page = json.loads(text)

    assert text == json.dumps(page, separators=(",", ":")) + "\n"
    assert list(page) == MEMBERS
    assert page["count"] == len(_records(page=page))


@pytest.mark.parametrize(("asset", "key"), KEYS)
def test_a_key_holds_the_records_of_its_metric_alone(asset: str, key: str) -> None:
    # As a fetch keeps them, since the key is the metric's name
    built = collected(asset=asset, key=key, raw=fixtures(asset=asset)[key])

    assert set(built["metric"]) == {key}


@pytest.mark.parametrize(("asset", "key"), KEYS)
def test_records_build_alike_whatever_pages_they_came_in(
    tmp_path: Path, asset: str, key: str
) -> None:
    # The fixture is one page, as a fetch of so few records is; cut in two, as
    # a longer series is, linked as the API links them, it is the same data
    page = _page(asset=asset, key=key)
    records = _records(page=page)
    half = len(records) // 2
    series = at(source=declared_source(asset=asset), key=key).url
    first = {
        **page,
        "next": f"{series}?format=json&page=2&page_size={half}",
        "results": records[:half],
    }
    second = {
        **page,
        "previous": f"{series}?format=json&page_size={half}",
        "results": records[half:],
    }

    content = _built(tmp_path=tmp_path, asset=asset, key=key, pages=[first, second])

    assert content == read_golden(asset=asset).content[key]


@pytest.mark.parametrize(("asset", "key"), KEYS)
def test_the_records_may_come_in_any_order(
    tmp_path: Path, asset: str, key: str
) -> None:
    # The API orders them by date alone, so a date's may come in any order
    page = _page(asset=asset, key=key)
    _records(page=page).reverse()

    content = _built(tmp_path=tmp_path, asset=asset, key=key, pages=[page])

    assert content == read_golden(asset=asset).content[key]


@pytest.mark.parametrize(("asset", "key"), KEYS)
def test_a_change_to_one_value_of_the_fixture_changes_its_hash(
    tmp_path: Path, asset: str, key: str
) -> None:
    page = _page(asset=asset, key=key)
    first = _records(page=page)[0]
    value = first["metric_value"]
    assert isinstance(value, float)
    first["metric_value"] = value + 0.01

    content = _built(tmp_path=tmp_path, asset=asset, key=key, pages=[page])

    assert content != read_golden(asset=asset).content[key]


@pytest.mark.integration
def test_the_hospital_admission_rate_is_paged_whole(tmp_path: Path) -> None:
    # Every week and age, about 1.3 MB in pages of 365, from the UKHSA's API
    source = declared_source(asset=HOSPITAL)
    (key,) = fixtures(asset=HOSPITAL)
    sleep = sleeper()

    with HttpClient(
        transport=httpx.HTTPTransport(),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        download = ukhsa_paged.fetch(
            client=client,
            source=source,
            located=at(source=source, key=key),
            into=tmp_path,
        )

    pages = [json.loads(page) for page in download.path.read_bytes().splitlines()]
    assert sum(len(page["results"]) for page in pages) == pages[0]["count"]

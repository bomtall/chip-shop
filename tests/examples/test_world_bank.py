import json
from typing import TYPE_CHECKING

import httpx
import pytest

from fryer.fetch import world_bank_paged
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from tests.examples.golden import ASSETS as EXAMPLES
from tests.examples.golden import (
    build,
    declared_source,
    every_key,
    fixtures,
    read_golden,
)
from tests.examples.synthetic import FAKE_NAME, fake_code
from tests.fetch.local import at, sleeper

if TYPE_CHECKING:
    from pathlib import Path

ASSETS = [asset for asset in EXAMPLES if asset.startswith("world_bank.")]
# Each indicator's one key, its id
KEYS = [(asset, key) for asset in ASSETS for key in fixtures(asset=asset)]


@pytest.mark.parametrize("asset", ASSETS)
def test_the_fixture_has_no_real_rows(asset: str) -> None:
    economies = every_key(asset=asset)

    assert all(fake_code(code=code) for code in economies["economy_code"])
    assert all(
        code3.startswith(code)
        for code, code3 in economies.select("economy_code", "economy_iso3_code").rows()
    )
    assert all(name.startswith(FAKE_NAME) for name in economies["economy_name"])


@pytest.mark.parametrize(("asset", "key"), KEYS)
def test_records_build_alike_whatever_pages_they_came_in(
    tmp_path: Path, asset: str, key: str
) -> None:
    # The fixture is one page, as a fetch of so few records is; cut in two, as
    # a longer series is, it is the same data
    metadata, records = json.loads(fixtures(asset=asset)[key].read_bytes())
    half = len(records) // 2
    pages = [
        [{**metadata, "pages": 2, "per_page": half}, records[:half]],
        [{**metadata, "page": 2, "pages": 2, "per_page": half}, records[half:]],
    ]
    split = tmp_path / f"{key}.ndjson"
    split.write_text(
        "".join(json.dumps(page, separators=(",", ":")) + "\n" for page in pages),
        encoding="utf-8",
    )

    content = build(asset=asset, key=key, raw=split, location=tmp_path / "store")

    assert content == read_golden(asset=asset).content[key]


@pytest.mark.parametrize(("asset", "key"), KEYS)
def test_a_change_to_one_value_of_the_fixture_changes_its_hash(
    tmp_path: Path, asset: str, key: str
) -> None:
    metadata, records = json.loads(fixtures(asset=asset)[key].read_bytes())
    first = next(record for record in records if record["value"] is not None)
    first["value"] += 1
    changed = tmp_path / f"{key}.ndjson"
    changed.write_text(
        json.dumps([metadata, records], separators=(",", ":")) + "\n",
        encoding="utf-8",
    )

    content = build(asset=asset, key=key, raw=changed, location=tmp_path / "store")

    assert content != read_golden(asset=asset).content[key]


@pytest.mark.integration
def test_the_population_is_paged_whole(tmp_path: Path) -> None:
    # Every economy and year, about 4 MB in pages of 1000, from the World Bank
    source = declared_source(asset="world_bank.population")
    located = at(source=source, key="SP.POP.TOTL")
    sleep = sleeper()

    with HttpClient(
        transport=httpx.HTTPTransport(),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        probed = world_bank_paged.probe(client=client, source=source, located=located)
        download = world_bank_paged.fetch(
            client=client, source=source, located=located, into=tmp_path
        )

    pages = [json.loads(page) for page in download.path.read_bytes().splitlines()]
    total = pages[0][0]["total"]
    assert sum(len(records) for _, records in pages) == total
    assert download.last_modified == probed.last_modified

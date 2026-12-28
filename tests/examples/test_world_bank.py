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
    collected,
    declaration,
    declared_source,
    every_key,
    fixtures,
    read_golden,
)
from tests.fetch.local import at, sleeper

if TYPE_CHECKING:
    from pathlib import Path

ASSETS = [asset for asset in EXAMPLES if asset.startswith("world_bank.")]
# Each indicator's one key, its id
KEYS = [(asset, key) for asset in ASSETS for key in fixtures(asset=asset)]
POPULATION = "world_bank.population"
# What a declaration says of its own indicator: its name, what it is and who
# to credit, its key, and its value's type, digits and bounds
OWN = {
    "name": True,
    "description": True,
    "attribution": True,
    "keys": {"values"},
    "table": {"columns": {"value": {"dtype", "digits", "bounds"}}},
}
# ISO 3166 leaves the codes from QM to QZ to its users, so no country has one,
# and the World Bank gives none to an economy or an aggregate
FAKE_FIRST = "Q"
FAKE_SECOND = ("M", "Z")
FAKE_NAME = "Synthetic "


def _fake(*, code: str) -> bool:
    low, high = FAKE_SECOND
    return code[:1] == FAKE_FIRST and low <= code[1:2] <= high


def _fields(*, dumped: dict[str, object], prefix: str) -> dict[str, object]:
    # Each field by its dotted path, so a failed comparison names the one that
    # differs, such as table.columns.unit.dtype, not the whole table
    fields: dict[str, object] = {}
    for name, value in dumped.items():
        if isinstance(value, dict):
            fields |= _fields(dumped=value, prefix=f"{prefix}{name}.")
        else:
            fields[f"{prefix}{name}"] = value
    return fields


def _shared(*, asset: str) -> dict[str, object]:
    return _fields(dumped=declaration(asset=asset).model_dump(exclude=OWN), prefix="")


@pytest.mark.parametrize("asset", [asset for asset in ASSETS if asset != POPULATION])
def test_each_declares_the_same_source_and_table_but_for_its_own_indicator(
    asset: str,
) -> None:
    # A copy in each declaration, as a declaration cannot leave its columns to
    # its pattern; so a change to one is made to every one. A case for each
    # copy, so a failure names the copy that drifted
    assert _shared(asset=asset) == _shared(asset=POPULATION)


@pytest.mark.parametrize(("asset", "key"), KEYS)
def test_each_says_and_credits_the_indicator_it_holds(asset: str, key: str) -> None:
    # So a copy made from another indicator's declaration names its own
    declared = declaration(asset=asset)

    assert f"the World Bank's indicator {key}," in declared.description
    assert declared.attribution.endswith(f" ({key}).")


@pytest.mark.parametrize("asset", ASSETS)
def test_the_fixture_has_no_real_rows(asset: str) -> None:
    economies = every_key(asset=asset)

    assert all(_fake(code=code) for code in economies["economy_code"])
    assert all(
        code3.startswith(code)
        for code, code3 in economies.select("economy_code", "economy_iso3_code").rows()
    )
    assert all(name.startswith(FAKE_NAME) for name in economies["economy_name"])


@pytest.mark.parametrize(("asset", "key"), KEYS)
def test_a_key_holds_the_records_of_its_indicator_alone(asset: str, key: str) -> None:
    # As a fetch keeps them, since the key is the indicator's id
    built = collected(asset=asset, key=key, raw=fixtures(asset=asset)[key])

    assert set(built["indicator_code"]) == {key}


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

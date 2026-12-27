import json
from typing import TYPE_CHECKING

import httpx
import pytest

from fryer.core.fetch_pattern import FetchPattern
from fryer.fetch import gho_odata
from fryer.fetch.client import HttpClient
from fryer.fetch.policy import POLITE
from tests.examples.golden import ASSETS as EXAMPLES
from tests.examples.golden import (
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
    from pathlib import Path

ASSETS = [
    asset
    for asset in EXAMPLES
    if (source := declaration(asset=asset).source) is not None
    and source.fetch == FetchPattern.GHO_ODATA
]
FIRST = "who.life_expectancy"
# Each indicator's one key, its code
KEYS = [(asset, key) for asset in ASSETS for key in fixtures(asset=asset)]
# A record is of a place and a year, and of the breakdowns its indicator has
PLACE_AND_YEAR = ("location_type", "location_code", "year")
BREAKDOWNS = ("dim1_code", "dim2_code", "dim3_code")
# ISO 3166 leaves the codes from QM to QZ to its users, so no country has one,
# and WHO gives none to a grouping of countries
FAKE_FIRST = "Q"
FAKE_SECOND = ("M", "Z")
FAKE_NAME = "Synthetic "
# Every number as WHO writes it, with nine decimals
NUMBERS = ("NumericValue", "Low", "High")
DECIMALS = 9


def _fake(*, code: str) -> bool:
    low, high = FAKE_SECOND
    return code[:1] == FAKE_FIRST and low <= code[1:2] <= high


def _fixture(*, asset: str) -> Path:
    (path,) = fixtures(asset=asset).values()
    return path


def _built(*, asset: str, answer: object, tmp_path: Path) -> str:
    path = tmp_path / _fixture(asset=asset).name
    path.write_text(json.dumps(answer, separators=(",", ":")) + "\n", encoding="utf-8")
    return build(asset=asset, key=path.stem, raw=path, location=tmp_path / "store")


def test_the_eighteen_indicators_are_read_alike() -> None:
    assert ASSETS == [
        "who.adult_obesity",
        "who.alcohol_consumption",
        "who.anaemia_in_young_children",
        "who.doctors_per_10000_people",
        "who.dtp3_vaccination",
        "who.early_death_from_chronic_disease",
        "who.fine_particulate_air_pollution",
        "who.health_spending_share_of_gdp",
        "who.healthy_life_expectancy",
        "who.life_expectancy",
        "who.malaria_incidence",
        "who.maternal_mortality",
        "who.measles_vaccination_first_dose",
        "who.people_living_with_hiv",
        "who.tobacco_use",
        "who.tuberculosis_incidence",
        "who.uhc_service_coverage_index",
        "who.under_five_mortality",
    ]


def test_each_declares_the_same_source_and_table_but_for_its_key_and_bounds() -> None:
    # A copy in each declaration, as a declaration cannot leave its columns to
    # its pattern; so a change to one is made to every one
    shared = {
        asset: declaration(asset=asset).model_dump(
            exclude={
                "name": True,
                "description": True,
                "attribution": True,
                "keys": True,
                "table": {
                    "primary_key": True,
                    "columns": {"__all__": {"bounds"}},
                },
            }
        )
        for asset in ASSETS
    }

    assert all(each == shared[FIRST] for each in shared.values())


@pytest.mark.parametrize("asset", ASSETS)
def test_each_key_is_a_place_a_year_and_the_breakdowns_its_records_have(
    asset: str,
) -> None:
    primary_key = declared_table(asset=asset).primary_key
    records = every_key(asset=asset)

    held = tuple(name for name in BREAKDOWNS if records[name].null_count() == 0)
    empty = [name for name in BREAKDOWNS if name not in held]
    assert primary_key == (*PLACE_AND_YEAR, *held)
    assert all(records[name].null_count() == len(records) for name in empty)


@pytest.mark.parametrize("asset", ASSETS)
def test_the_fixture_has_no_real_rows(asset: str) -> None:
    records = every_key(asset=asset)

    assert all(_fake(code=code) for code in records["location_code"])
    assert all(
        _fake(code=code) for code in records["parent_location_code"].drop_nulls()
    )
    for name in ("parent_location", "comments"):
        assert all(each.startswith(FAKE_NAME) for each in records[name].drop_nulls())


@pytest.mark.parametrize("asset", ASSETS)
def test_the_fixture_is_written_as_the_api_writes_it(asset: str) -> None:
    # One line, in ASCII, every number with nine decimals, a count too
    written = _fixture(asset=asset).read_bytes()
    answer = json.loads(written, parse_float=str)

    assert written.count(b"\n") == 1
    assert written.isascii()
    assert answer["@odata.count"] == len(answer["value"])
    numbers = [
        record[name]
        for record in answer["value"]
        for name in NUMBERS
        if record[name] is not None
    ]
    assert numbers
    assert all(len(each.partition(".")[2]) == DECIMALS for each in numbers)


@pytest.mark.parametrize(("asset", "key"), KEYS)
def test_a_key_holds_the_records_of_its_indicator_alone(asset: str, key: str) -> None:
    # As a fetch keeps them, since the key is the indicator's code
    built = collected(asset=asset, key=key, raw=fixtures(asset=asset)[key])

    assert set(built["indicator_code"]) == {key}


@pytest.mark.parametrize(("asset", "key"), KEYS)
def test_the_records_may_come_in_any_order(
    tmp_path: Path, asset: str, key: str
) -> None:
    # As the API sends some indicators in no order of their ids
    answer = json.loads(_fixture(asset=asset).read_bytes())
    answer["value"] = answer["value"][::-1]

    content = _built(asset=asset, answer=answer, tmp_path=tmp_path)

    assert content == read_golden(asset=asset).content[key]


@pytest.mark.parametrize(("asset", "key"), KEYS)
def test_a_change_to_one_value_of_the_fixture_changes_its_hash(
    tmp_path: Path, asset: str, key: str
) -> None:
    answer = json.loads(_fixture(asset=asset).read_bytes())
    answer["value"][0]["NumericValue"] += 1

    content = _built(asset=asset, answer=answer, tmp_path=tmp_path)

    assert content != read_golden(asset=asset).content[key]


@pytest.mark.integration
def test_the_uhc_index_is_fetched_whole(tmp_path: Path) -> None:
    # Every place and year, about 3 MB in one answer, from WHO
    source = declared_source(asset="who.uhc_service_coverage_index")
    located = at(source=source, key="UHC_INDEX_REPORTED")
    sleep = sleeper()

    with HttpClient(
        transport=httpx.HTTPTransport(),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        probed = gho_odata.probe(client=client, source=source, located=located)
        download = gho_odata.fetch(
            client=client, source=source, located=located, into=tmp_path
        )

    answer = json.loads(download.path.read_bytes())
    assert len(answer["value"]) == answer["@odata.count"]
    assert download.last_modified == probed.last_modified

from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.core.period import Step, first_day
from tests.examples.golden import (
    build,
    collected,
    declared_table,
    every_key,
    fixtures,
    read_golden,
)

if TYPE_CHECKING:
    from pathlib import Path

WHOLE = (
    "estat.ai_use_by_enterprises",
    "estat.electricity_generation_monthly",
    "estat.population_change",
    "estat.unemployment_monthly",
)
# Served gzipped whole, so fetched a unit a key
BY_UNIT = ("estat.gdp_main_components_quarterly", "estat.hicp_monthly")
ASSETS = WHOLE + BY_UNIT
# Where the source holds a value back, which these fixtures show
HELD_BACK = (
    "estat.ai_use_by_enterprises",
    "estat.electricity_generation_monthly",
    "estat.population_change",
)
# No geo code Eurostat gives starts ZZ, so no fixture row can be a real place's
FAKE_GEO = "ZZ"
# Each SDMX-CSV file's first columns and its last, with its dimensions between
FIRST = ["DATAFLOW", "LAST UPDATE", "freq"]
LAST = ["TIME_PERIOD", "OBS_VALUE", "OBS_FLAG", "CONF_STATUS"]
CRLF = "\r\n"
# The step whose keys each frequency's periods are written as
STEPS = {"annual": Step.YEAR, "quarterly": Step.QUARTER, "monthly": Step.MONTH}


@pytest.mark.parametrize("asset", ASSETS)
def test_the_fixture_has_no_real_rows(asset: str) -> None:
    built = every_key(asset=asset)

    assert all(geo.startswith(FAKE_GEO) for geo in built["geo"])


@pytest.mark.parametrize("asset", ASSETS)
def test_the_fixture_is_written_as_the_source_writes_it(asset: str) -> None:
    # Its columns in the order declared, and every line ended with CRLF
    declared = list(declared_table(asset=asset).source_names().values())
    for raw in fixtures(asset=asset).values():
        text = raw.read_bytes().decode("utf-8")
        header = text.partition(CRLF)[0].split(",")
        assert header == declared
        assert header[: len(FIRST)] == FIRST
        assert header[-len(LAST) :] == LAST
        assert text.endswith(CRLF)
        assert text.count("\n") == text.count(CRLF)


@pytest.mark.parametrize("asset", ASSETS)
def test_each_period_is_written_as_a_key_of_its_frequency(asset: str) -> None:
    built = every_key(asset=asset)

    for frequency, period in built.select("freq", "time_period").iter_rows():
        first_day(step=STEPS[frequency], key=period)


@pytest.mark.parametrize("asset", BY_UNIT)
def test_a_key_holds_only_its_own_unit(asset: str) -> None:
    for key, raw in fixtures(asset=asset).items():
        built = collected(asset=asset, key=key, raw=raw)

        assert set(built["unit"]) == {key}


@pytest.mark.parametrize("asset", HELD_BACK)
def test_a_value_held_back_is_null_and_says_why(asset: str) -> None:
    built = every_key(asset=asset)
    empty = built.filter(pl.col("obs_value").is_null())

    assert empty.height > 0
    assert empty.filter(
        pl.col("obs_flag").is_null() & pl.col("conf_status").is_null()
    ).is_empty()


@pytest.mark.parametrize("asset", ASSETS)
def test_a_change_to_one_value_changes_the_hash(tmp_path: Path, asset: str) -> None:
    key, raw = next(iter(fixtures(asset=asset).items()))
    # The source quotes nothing, so a field is what lies between two commas
    header, first, *rest = raw.read_bytes().decode("utf-8").split(CRLF)
    fields = first.split(",")
    column = header.split(",").index("OBS_VALUE")
    fields[column] = str(float(fields[column]) + 1)
    changed = tmp_path / raw.name
    changed.write_bytes(CRLF.join([header, ",".join(fields), *rest]).encode("utf-8"))

    content = build(asset=asset, key=key, raw=changed, location=tmp_path / "store")

    assert content != read_golden(asset=asset).content[key]

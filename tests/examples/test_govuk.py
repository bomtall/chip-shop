import csv
import io
from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import DType
from fryer.core.fetch_pattern import FetchPattern
from tests.examples.golden import (
    ASSETS,
    build,
    declaration,
    declared_source,
    declared_table,
    every_key,
    fixtures,
    read_golden,
)

if TYPE_CHECKING:
    from pathlib import Path

GOVUK = [
    asset
    for asset in ASSETS
    if (source := declaration(asset=asset).source) is not None
    and source.fetch == FetchPattern.GOVUK_ATTACHMENT
]
KEY = "all"
SITE = "https://www.gov.uk/"
CONTENT_API = f"{SITE}api/content/"
BOM = b"\xef\xbb\xbf"
CRLF = b"\r\n"
# Each fuel's two tables: by region, then by strategic authority
FUELS = [
    (
        "desnz.electricity_consumption_by_region",
        "desnz.electricity_consumption_by_strategic_authority",
    ),
    (
        "desnz.gas_consumption_by_region",
        "desnz.gas_consumption_by_strategic_authority",
    ),
]
ENERGY = [asset for tables in FUELS for asset in tables]
BY_REGION = FUELS[0][0]
# Before the measures: the year, the area's code and its name
AREA = 3
# No GSS entity code has 99 after its letter, and an area of no GSS code is
# named for what it is, so no fixture area is real
FAKE_CODE = "99"
FAKE_NAME = "Synthetic"
# What each Defra fixture names, every one invented
FAKE_THING = {
    "defra.straights_feed_prices": "feedstuff",
    "defra.wholesale_fruit_and_vegetable_prices": "item",
}
FAKE_PREFIX = "synthetic_"
# How each file is written: a byte order mark first or not, and how it ends
# each line
WRITTEN = {
    **dict.fromkeys(ENERGY, (b"", CRLF)),
    "defra.straights_feed_prices": (BOM, CRLF),
    "defra.wholesale_fruit_and_vegetable_prices": (b"", b"\n"),
}


def _rows(*, asset: str) -> list[list[str]]:
    text = fixtures(asset=asset)[KEY].read_bytes().decode("utf-8-sig")
    return list(csv.reader(io.StringIO(text, newline="")))


def test_the_six_datasets_a_govuk_page_attaches() -> None:
    assert GOVUK == [
        "defra.straights_feed_prices",
        "defra.wholesale_fruit_and_vegetable_prices",
        "desnz.electricity_consumption_by_region",
        "desnz.electricity_consumption_by_strategic_authority",
        "desnz.gas_consumption_by_region",
        "desnz.gas_consumption_by_strategic_authority",
    ]


@pytest.mark.parametrize("asset", GOVUK)
def test_each_reads_the_page_its_terms_are_on(asset: str) -> None:
    # The Content API's item of the page, so the file is found where the
    # licence it is under is stated
    source = declared_source(asset=asset)

    assert source.url == source.terms.replace(SITE, CONTENT_API, 1)
    assert source.url.startswith(CONTENT_API)


@pytest.mark.parametrize(("region", "authority"), FUELS)
def test_each_fuel_declares_its_two_tables_alike_but_for_their_areas(
    region: str, authority: str
) -> None:
    # A copy in each declaration, as a declaration cannot leave its columns to
    # its pattern; so a change to one is made to the other
    tables = [declared_table(asset=asset) for asset in (region, authority)]
    sources = [declared_source(asset=asset) for asset in (region, authority)]
    measures = [list(table.columns.items())[AREA:] for table in tables]

    assert measures[0] == measures[1]
    assert sources[0].model_dump(exclude={"params"}) == sources[1].model_dump(
        exclude={"params"}
    )
    assert declaration(asset=region).keys == declaration(asset=authority).keys


def test_a_measure_both_fuels_have_is_declared_alike_but_for_its_bounds() -> None:
    # A home's gas meter uses several times what its electricity meter does
    electricity, gas = (declared_table(asset=region).columns for region, _ in FUELS)
    shared = [name for name in gas if name in electricity][AREA:]

    assert shared == list(gas)[AREA:]
    for name in shared:
        assert electricity[name].model_dump(exclude={"bounds"}) == gas[name].model_dump(
            exclude={"bounds"}
        ), name


@pytest.mark.parametrize("asset", ENERGY)
def test_no_area_of_an_energy_fixture_is_real(asset: str) -> None:
    built = every_key(asset=asset)
    code, name = list(declared_table(asset=asset).columns)[1:AREA]

    assert all(each.startswith(FAKE_NAME) for each in built[name])
    assert all(each[1:3] == FAKE_CODE or FAKE_NAME in each for each in built[code])


@pytest.mark.parametrize(("asset", "column"), FAKE_THING.items())
def test_nothing_a_defra_fixture_prices_is_real(asset: str, column: str) -> None:
    built = every_key(asset=asset)

    assert all(each.startswith(FAKE_PREFIX) for each in built[column])


@pytest.mark.parametrize("asset", GOVUK)
def test_each_fixture_is_written_as_its_source_writes_it(asset: str) -> None:
    # Headed as declared, nothing quoted, each line ended as the source ends
    # its lines, after a byte order mark where the source writes one
    raw = fixtures(asset=asset)[KEY].read_bytes()
    mark, ending = WRITTEN[asset]
    header = raw.removeprefix(mark).partition(ending)[0].decode("utf-8")

    assert raw.startswith(mark)
    assert raw.endswith(ending)
    assert raw.count(b"\n") == raw.count(ending)
    assert b'"' not in raw
    assert header.split(",") == list(
        declared_table(asset=asset).source_names().values()
    )


def test_an_empty_field_is_null_and_a_whole_number_reads_as_a_float() -> None:
    # As the energy tables leave a measure they have not got, and write a whole
    # number in a column of fractions without its point
    header, *rows = _rows(asset=BY_REGION)
    built = every_key(asset=BY_REGION)

    for name, source_name in declared_table(asset=BY_REGION).source_names().items():
        at = header.index(source_name)
        assert built[name].null_count() == [row[at] for row in rows].count(""), name
    at = header.index("Domestic_mean_consumption_kWh_per_household")
    assert rows[0][at] == "3511"
    assert built["domestic_mean_consumption_kwh_per_household"][0] == float(rows[0][at])


@pytest.mark.parametrize("asset", GOVUK)
def test_a_change_to_one_price_or_measure_changes_the_hash(
    tmp_path: Path, asset: str
) -> None:
    raw = fixtures(asset=asset)[KEY]
    mark, ending = WRITTEN[asset]
    header, first, *rest = raw.read_bytes().removeprefix(mark).split(ending)
    table = declared_table(asset=asset)
    floats = [
        header.split(b",").index(source.encode("utf-8"))
        for name, source in table.source_names().items()
        if table.columns[name].dtype == DType.F64
    ]
    fields = first.split(b",")
    column = next(at for at in floats if fields[at])
    fields[column] = str(float(fields[column]) + 1).encode("utf-8")
    changed = tmp_path / raw.name
    changed.write_bytes(mark + ending.join([header, b",".join(fields), *rest]))

    content = build(asset=asset, key=KEY, raw=changed, location=tmp_path / "store")

    assert content != read_golden(asset=asset).content[KEY]

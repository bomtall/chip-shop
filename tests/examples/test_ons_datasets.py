import shutil
from typing import TYPE_CHECKING

import pytest

from fryer.clean.sheet_cells import sheet_cells
from fryer.core.fetch_pattern import FetchPattern
from fryer.core.sheet_layout import Cell, layout_of
from fryer.core.workbook import open_workbook
from tests.examples.golden import (
    ASSETS,
    build,
    collected,
    declaration,
    declared_source,
    fixtures,
    read_golden,
)
from tests.examples.zipped import served
from tests.fetch.ons_pages import XLSX

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.workbook import Workbook

DATASETS = [
    asset
    for asset in ASSETS
    if (source := declaration(asset=asset).source) is not None
    and source.fetch == FetchPattern.ONS_DATASET
]
KEY = "all"
SITE = "https://www.ons.gov.uk/"
# Every fixture's cover is of a synthetic workbook, invented for these tests
COVER, FAKE = "Cover", "Synthetic "
FAKE_SOURCE = "Source: synthetic data"
GAS = "ons.gas_system_average_price"
# Excel writes 1.7004 as the double nearest it, to 17 significant digits
WRITTEN, READ = "1.7003999999999999", 1.7004


def _workbook(*, asset: str, tmp_path: Path) -> Workbook:
    zipped = served(raw=fixtures(asset=asset)[KEY], into=tmp_path)
    return open_workbook(data=zipped.read_bytes())


def test_the_eight_datasets_an_ons_page_links_to() -> None:
    assert DATASETS == [
        "ons.automotive_fuel_spending",
        "ons.energy_performance_certificates_for_existing_homes",
        "ons.gas_system_average_price",
        "ons.potential_redundancies",
        "ons.revolut_card_spending_by_sector",
        "ons.rightmove_new_listings",
        "ons.ship_visits_to_major_ports",
        "ons.uk_flights",
    ]


@pytest.mark.parametrize("asset", DATASETS)
def test_each_reads_the_page_its_terms_are_on_from_the_ons_alone(asset: str) -> None:
    # The dataset's page, whose footer states the licence its files are under
    source = declared_source(asset=asset)

    assert source.url == source.terms
    assert source.url is not None
    assert source.url.startswith(SITE)
    assert source.hosts == ("www.ons.gov.uk",)


@pytest.mark.parametrize("asset", DATASETS)
def test_each_reads_an_xlsx_file(asset: str) -> None:
    source = declared_source(asset=asset)

    assert source.params["media_type"] == XLSX
    assert source.params["filename_suffix"] == ".xlsx"


@pytest.mark.parametrize("asset", DATASETS)
def test_no_fixture_is_of_a_real_workbook(asset: str, tmp_path: Path) -> None:
    cover = sheet_cells(workbook=_workbook(asset=asset, tmp_path=tmp_path), sheet=COVER)

    title = cover.text(cell=Cell(row=1, column=1))
    source = cover.text(cell=Cell(row=3, column=1))
    assert title is not None
    assert title.startswith(FAKE)
    assert source is not None
    assert source.startswith(FAKE_SOURCE)


@pytest.mark.parametrize("asset", DATASETS)
def test_each_fixture_holds_its_table_among_others_as_the_ons_lays_one_out(
    asset: str, tmp_path: Path
) -> None:
    # A cover, contents and notes, then the table read and another beside it
    sheets = _workbook(asset=asset, tmp_path=tmp_path).reader.sheet_names
    sheet = layout_of(source=declared_source(asset=asset)).sheet

    assert sheets[:3] == [COVER, "Contents", "Notes"]
    assert sheets.index(sheet) == len(sheets) - 2


def test_a_double_excel_writes_to_17_digits_is_kept_as_it_reads() -> None:
    sheet = fixtures(asset=GAS)[KEY] / "xl/worksheets/sheet4.xml"
    built = collected(asset=GAS, key=KEY, raw=fixtures(asset=GAS)[KEY])

    assert f"<v>{WRITTEN}</v>" in sheet.read_text(encoding="utf-8")
    assert built["sap_pence_per_kwh"][1] == READ


@pytest.mark.parametrize("asset", DATASETS)
def test_a_change_to_one_value_changes_the_hash(asset: str, tmp_path: Path) -> None:
    raw = fixtures(asset=asset)[KEY]
    changed = tmp_path / raw.name
    shutil.copytree(raw, changed)
    sheet = changed / "xl/worksheets/sheet4.xml"
    lines = sheet.read_text(encoding="utf-8").splitlines(keepends=True)
    # The last number of the last row: a cell of a value, not of a string
    last = next(at for at in reversed(range(len(lines))) if "<row " in lines[at])
    cells = lines[last].split("<c ")
    at = next(
        at
        for at in reversed(range(len(cells)))
        if "<v>" in cells[at] and 't="s"' not in cells[at]
    )
    before, _, rest = cells[at].partition("<v>")
    value, _, after = rest.partition("</v>")
    cells[at] = f"{before}<v>{int(float(value)) + 1}</v>{after}"
    lines[last] = "<c ".join(cells)
    sheet.write_text("".join(lines), encoding="utf-8")

    content = build(asset=asset, key=KEY, raw=changed, location=tmp_path / "store")

    assert content != read_golden(asset=asset).content[KEY]

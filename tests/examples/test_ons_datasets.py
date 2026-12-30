import shutil
from dataclasses import dataclass
from typing import TYPE_CHECKING

import polars as pl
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
    declared_table,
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
# Every fixture's first sheet, its cover or its contents, is of a synthetic
# workbook, invented for these tests
FAKE = "Synthetic "
FAKE_SOURCE = "Source: synthetic data"


@dataclass(frozen=True, kw_only=True)
class Sheets:
    # How a fixture lays out its workbook's sheets, named and ordered as the
    # real one's, though some of its tables are left out: every sheet before
    # the table read, the first its cover or its contents, and how many follow
    # it
    first: tuple[str, ...]
    after: int


# The real-time indicators laid out as 16.1b's eight are: a cover, contents
# and notes, then the table read and another beside it
COVER = "Cover"
REAL_TIME = Sheets(first=(COVER, "Contents", "Notes"), after=1)
# The housing analysis team's affordability workbooks: contents, metadata and
# terms, then a table a sheet, the last read
AFFORDABILITY = ("Contents", "Metadata", "Terms and Conditions")
# Each of the others by every sheet before the table read
LAYOUTS = {
    "ons.automotive_fuel_spending": REAL_TIME,
    "ons.business_insights_trading_status": Sheets(
        first=("Read me", "Table of Contents", "Notes (3)"), after=1
    ),
    "ons.direct_debit_failure_rates": REAL_TIME,
    "ons.dwelling_stock_by_tenure": Sheets(first=("Contents", "Notes"), after=1),
    "ons.energy_performance_certificates_for_existing_homes": REAL_TIME,
    "ons.gas_system_average_price": REAL_TIME,
    "ons.housing_purchase_affordability_by_local_authority": Sheets(
        first=AFFORDABILITY, after=0
    ),
    "ons.housing_purchase_affordability_by_region": Sheets(
        first=(*AFFORDABILITY, "3a"), after=0
    ),
    "ons.potential_redundancies": REAL_TIME,
    "ons.private_rental_affordability_by_local_authority": Sheets(
        first=(*AFFORDABILITY, "Table 3"), after=0
    ),
    "ons.private_rents": Sheets(first=("Cover sheet", "Contents", "Notes"), after=0),
    "ons.producer_price_indices": Sheets(
        first=("Cover sheet", "Contents", "Notes", "Description", "Weights"), after=0
    ),
    "ons.region_to_region_payment_flows": Sheets(
        first=("Cover Sheet", "Contents"), after=1
    ),
    "ons.retail_footfall_by_region": REAL_TIME,
    "ons.revolut_card_spending_by_sector": REAL_TIME,
    "ons.rightmove_new_listings": REAL_TIME,
    "ons.ship_visits_to_major_ports": REAL_TIME,
    "ons.subnational_trade": Sheets(
        first=("Cover Notes", "Data Notes", "Table of Contents", "Table 1 Total Trade"),
        after=1,
    ),
    "ons.textkernel_new_online_job_adverts_by_region": REAL_TIME,
    "ons.uk_flights": REAL_TIME,
}
GAS = "ons.gas_system_average_price"
BICS = "ons.business_insights_trading_status"
# The survey's smallest band of size, which it writes with a space after it in
# the waves from 139, as its fixture's shared strings hold each, and the one
# name it is read to
SMALLEST, SPACED, BAND = "0 - 9", "0 - 9 ", "0_to_9"
# Excel writes 1.7004 as the double nearest it, to 17 significant digits
WRITTEN, READ = "1.7003999999999999", 1.7004


def _workbook(*, asset: str, tmp_path: Path) -> Workbook:
    zipped = served(raw=fixtures(asset=asset)[KEY], into=tmp_path)
    return open_workbook(data=zipped.read_bytes())


def _sheets(*, asset: str, tmp_path: Path) -> list[str]:
    return _workbook(asset=asset, tmp_path=tmp_path).reader.sheet_names


def _sheet_read(*, asset: str) -> str:
    return layout_of(source=declared_source(asset=asset)).sheet


def test_the_datasets_an_ons_page_links_to() -> None:
    assert DATASETS == [
        "ons.automotive_fuel_spending",
        "ons.business_insights_trading_status",
        "ons.direct_debit_failure_rates",
        "ons.dwelling_stock_by_tenure",
        "ons.energy_performance_certificates_for_existing_homes",
        "ons.gas_system_average_price",
        "ons.housing_purchase_affordability_by_local_authority",
        "ons.housing_purchase_affordability_by_region",
        "ons.potential_redundancies",
        "ons.private_rental_affordability_by_local_authority",
        "ons.private_rents",
        "ons.producer_price_indices",
        "ons.region_to_region_payment_flows",
        "ons.retail_footfall_by_region",
        "ons.revolut_card_spending_by_sector",
        "ons.rightmove_new_listings",
        "ons.ship_visits_to_major_ports",
        "ons.subnational_trade",
        "ons.textkernel_new_online_job_adverts_by_region",
        "ons.uk_flights",
    ]
    assert list(LAYOUTS) == DATASETS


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
    cover = sheet_cells(
        workbook=_workbook(asset=asset, tmp_path=tmp_path),
        sheet=LAYOUTS[asset].first[0],
    )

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
    # So the table read is found by its name among others, not by its place
    sheets = _sheets(asset=asset, tmp_path=tmp_path)
    expected = LAYOUTS[asset]
    read = sheets.index(_sheet_read(asset=asset))

    assert sheets[:read] == list(expected.first)
    assert len(sheets) - 1 - read == expected.after


def test_a_double_excel_writes_to_17_digits_is_kept_as_it_reads() -> None:
    sheet = fixtures(asset=GAS)[KEY] / "xl/worksheets/sheet4.xml"
    built = collected(asset=GAS, key=KEY, raw=fixtures(asset=GAS)[KEY])

    assert f"<v>{WRITTEN}</v>" in sheet.read_text(encoding="utf-8")
    assert built["sap_pence_per_kwh"][1] == READ


def test_a_band_the_survey_writes_with_a_space_after_it_is_one_band() -> None:
    # As the reader trims the space, which the map need not list
    raw = fixtures(asset=BICS)[KEY]
    strings = (raw / "xl/sharedStrings.xml").read_text(encoding="utf-8")
    bands = declared_table(asset=BICS).columns["industry_or_size_band"].map
    built = collected(asset=BICS, key=KEY, raw=raw)

    assert f">{SMALLEST}<" in strings
    assert f">{SPACED}<" in strings
    assert bands is not None
    assert SMALLEST in bands
    assert SPACED not in bands
    # One row of it a wave, under one name
    assert built.filter(pl.col("industry_or_size_band") == BAND).height == (
        built["wave"].n_unique()
    )


@pytest.mark.parametrize("asset", DATASETS)
def test_a_change_to_one_value_changes_the_hash(asset: str, tmp_path: Path) -> None:
    raw = fixtures(asset=asset)[KEY]
    changed = tmp_path / raw.name
    shutil.copytree(raw, changed)
    # Each fixture's sheets are its parts in order, sheet1.xml the first
    place = _sheets(asset=asset, tmp_path=tmp_path).index(_sheet_read(asset=asset)) + 1
    sheet = changed / f"xl/worksheets/sheet{place}.xml"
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

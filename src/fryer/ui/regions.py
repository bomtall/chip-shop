from typing import TYPE_CHECKING

import polars as pl

from fryer.derive.regions import REGION

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

# The regions a subject dashboard is picked by, as the aggregates place their
# rows in them, and the whole a dashboard's regions make together: England
# and Wales, or Great Britain, by the codes the ONS gives them
ENGLAND_AND_WALES = "K04000001"
GREAT_BRITAIN = "K03000001"
# As the ONS names its areas: the wholes, England's nine regions, and Wales
# and Scotland by their countries, as they have none
REGION_NAMES: Mapping[str, str] = {
    ENGLAND_AND_WALES: "England and Wales",
    GREAT_BRITAIN: "Great Britain",
    "E12000001": "North East",
    "E12000002": "North West",
    "E12000003": "Yorkshire and The Humber",
    "E12000004": "East Midlands",
    "E12000005": "West Midlands",
    "E12000006": "East of England",
    "E12000007": "London",
    "E12000008": "South East",
    "E12000009": "South West",
    "W92000004": "Wales",
    "S92000003": "Scotland",
}


def name_of(*, region: str) -> str:
    # A region the names lack, as a synthetic example's, is shown by its code
    return REGION_NAMES.get(region, region)


def region_choices(*, regions: Iterable[str], whole: str) -> dict[str, str]:
    # By name, the whole first and the rest in the order of their codes
    codes = [whole, *sorted(set(regions) - {whole})]
    return {name_of(region=code): code for code in codes}


def in_region(*, frame: pl.LazyFrame, region: str, whole: str) -> pl.LazyFrame:
    # The whole the regions make is every row
    if region == whole:
        return frame
    return frame.filter(pl.col(REGION) == region)


def year_options(*, years: Iterable[int]) -> tuple[str, ...]:
    # Newest first, so a page opens on the newest year, which its text says
    # is still being filled in
    return tuple(str(year) for year in sorted(years, reverse=True))

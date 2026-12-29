from dataclasses import dataclass
from typing import TYPE_CHECKING

import polars as pl

if TYPE_CHECKING:
    from collections.abc import Sequence

# The GSS codes the tests place rows by: England, a few of its regions, and
# Wales and Scotland, which have none
ENGLAND = "E92000001"
LONDON, SOUTH_EAST, EAST_MIDLANDS = "E12000007", "E12000008", "E12000004"
WALES, SCOTLAND = "W92000004", "S92000003"
# The pseudo region the directory gives a postcode in Wales
WALES_PSEUDO = "W99999999"
LSOA_COLUMNS = ("lsoa_2021_code", "lsoa_2011_code")


@dataclass(frozen=True, kw_only=True)
class Postcode:
    # As the directory places a postcode: in an LSOA of each census, and a
    # region, a pseudo one in Wales, or none without a grid reference
    lsoa_2021: str | None
    lsoa_2011: str | None
    region: str | None
    country: str = ENGLAND


def directory_of(*, postcodes: Sequence[Postcode]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "lsoa_2021_code": [each.lsoa_2021 for each in postcodes],
            "lsoa_2011_code": [each.lsoa_2011 for each in postcodes],
            "region_code": [each.region for each in postcodes],
            "country_code": [each.country for each in postcodes],
        },
        schema=dict.fromkeys((*LSOA_COLUMNS, "region_code", "country_code"), pl.String),
    )

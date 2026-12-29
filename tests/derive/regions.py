from dataclasses import dataclass
from typing import TYPE_CHECKING

import polars as pl

from fryer.derive.regions import CENSUS_LSOAS

if TYPE_CHECKING:
    from collections.abc import Sequence

# The GSS codes the tests place rows by: England, a few of its regions, and
# Wales and Scotland, which have none
ENGLAND = "E92000001"
NORTH_EAST, EAST_MIDLANDS = "E12000001", "E12000004"
LONDON, SOUTH_EAST = "E12000007", "E12000008"
WALES, SCOTLAND = "W92000004", "S92000003"
# The pseudo regions the directory gives a postcode in Wales and in Scotland
WALES_PSEUDO, SCOTLAND_PSEUDO = "W99999999", "S99999999"
DISTRICT = "local_authority_district_code"


@dataclass(frozen=True, kw_only=True)
class Postcode:
    # As the directory places a postcode: in an LSOA of each census, and a
    # region, a pseudo one in Wales, or none without a grid reference; and in
    # a district, which only some builds read
    lsoa_2021: str | None
    lsoa_2011: str | None
    region: str | None
    country: str = ENGLAND
    district: str | None = None


def directory_of(*, postcodes: Sequence[Postcode]) -> pl.LazyFrame:
    return pl.LazyFrame(
        {
            "lsoa_2021_code": [each.lsoa_2021 for each in postcodes],
            "lsoa_2011_code": [each.lsoa_2011 for each in postcodes],
            "region_code": [each.region for each in postcodes],
            "country_code": [each.country for each in postcodes],
            DISTRICT: [each.district for each in postcodes],
        },
        schema=dict.fromkeys(
            (*CENSUS_LSOAS, "region_code", "country_code", DISTRICT), pl.String
        ),
    )

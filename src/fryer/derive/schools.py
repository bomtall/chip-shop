from enum import StrEnum, auto
from typing import TYPE_CHECKING

import polars as pl

from fryer.derive.regions import PSEUDO_SUFFIX, majority_regions

if TYPE_CHECKING:
    from collections.abc import Mapping

# Each school's key stage 4 results ranked within its year among England's
# state-funded mainstream schools, so a school is set only against those that
# sat the same exams: a year in which every school does better, or one whose
# grades are given otherwise, moves no school's rank, and a school rises only
# by doing better than the others


class Headline(StrEnum):
    # The headline measures the performance tables publish, as the
    # aggregates name them; a year has those published for it alone
    ATTAINMENT8 = auto()
    PROGRESS8 = auto()
    ENGMATH_5 = auto()
    ENGMATH_4 = auto()


class Sector(StrEnum):
    # State-funded schools, mainstream or special, which the national
    # figures count; and independent and non-maintained special schools,
    # which charge fees and which they do not. Only mainstream schools are
    # ranked: a special school's pupils sit other exams, and an independent
    # school's figures leave out the certificates many of them take instead
    # of GCSEs
    MAINSTREAM = auto()
    SPECIAL = auto()
    INDEPENDENT = auto()


class Level(StrEnum):
    LOCAL_AUTHORITY = auto()
    REGION = auto()


# The directory's columns coding a council as the performance tables do
COUNCIL_CODES = ("county_code", "local_authority_district_code")
# The column of the performance tables each measure is read from
SOURCES: Mapping[Headline, str] = {
    Headline.ATTAINMENT8: "attainment8_average",
    Headline.PROGRESS8: "progress8_average",
    Headline.ENGMATH_5: "engmath_95_percent",
    Headline.ENGMATH_4: "engmath_94_percent",
}
# Written as per cent, kept as a share, as every share here is
PER_CENT = frozenset({Headline.ENGMATH_5, Headline.ENGMATH_4})
# The type groups of the data set's version, each in its sector; a type a
# version adds fails the build until it is placed in one
SECTORS: Mapping[str, Sector] = {
    "city_technology_college": Sector.MAINSTREAM,
    "community_school": Sector.MAINSTREAM,
    "converter_academies": Sector.MAINSTREAM,
    "foundation_school": Sector.MAINSTREAM,
    "free_schools": Sector.MAINSTREAM,
    "further_education_14_16_colleges": Sector.MAINSTREAM,
    "sponsored_academies": Sector.MAINSTREAM,
    "studio_schools": Sector.MAINSTREAM,
    "university_technical_college": Sector.MAINSTREAM,
    "voluntary_aided_school": Sector.MAINSTREAM,
    "voluntary_controlled_school": Sector.MAINSTREAM,
    "community_special_school": Sector.SPECIAL,
    "converter_academies_special_school": Sector.SPECIAL,
    "foundation_special_school": Sector.SPECIAL,
    "free_schools_special_school": Sector.SPECIAL,
    "sponsored_academies_special_school": Sector.SPECIAL,
    "independent_schools": Sector.INDEPENDENT,
    "independent_special_schools": Sector.INDEPENDENT,
    "non_maintained_special_schools": Sector.INDEPENDENT,
}
# What the performance tables write in place of a number: c, held back to
# protect pupils' confidentiality; u, of low reliability; z, not applicable
MARKERS = ("c", "u", "z")
# The rows of all the school's pupils, not of a group of them
TOTAL = "total"
PERCENTILE = "_percentile"


def percentile_of(*, measure: Headline) -> str:
    return f"{measure}{PERCENTILE}"


def percentiles(
    *, key_stage_4_school_performance: pl.LazyFrame, postcode_directory: pl.LazyFrame
) -> pl.LazyFrame:
    # Every school of every year the key holds, ranked or not, as the
    # national figures count special schools too
    return _ranked(
        schools=key_stage_4_school_performance, postcode_directory=postcode_directory
    )


def by_area(
    *, key_stage_4_school_performance: pl.LazyFrame, postcode_directory: pl.LazyFrame
) -> pl.LazyFrame:
    # The median percentile of the schools ranked in each council and region,
    # a year and a measure a row; a school its council places in no region
    # counts in its council alone, and an area with no school ranked on a
    # measure in a year has no row of it
    ranked = _ranked(
        schools=key_stage_4_school_performance, postcode_directory=postcode_directory
    ).unpivot(
        index=["year", "la_code", "region_code"],
        on=[percentile_of(measure=measure) for measure in Headline],
        variable_name="measure",
        value_name="percentile",
    )
    placed = ranked.drop_nulls("percentile").with_columns(
        pl.col("measure").str.strip_suffix(PERCENTILE)
    )
    return pl.concat(
        [
            _medians(ranked=placed, column="la_code", level=Level.LOCAL_AUTHORITY),
            _medians(
                ranked=placed.drop_nulls("region_code"),
                column="region_code",
                level=Level.REGION,
            ),
        ]
    )


def _medians(*, ranked: pl.LazyFrame, column: str, level: Level) -> pl.LazyFrame:
    return (
        ranked.group_by("year", "measure", area_code=column)
        .agg(
            schools=pl.len().cast(pl.Int64),
            median_percentile=pl.col("percentile").median(),
        )
        .select(
            "year",
            level=pl.lit(level.value),
            area_code="area_code",
            measure="measure",
            schools="schools",
            median_percentile="median_percentile",
        )
    )


def _ranked(*, schools: pl.LazyFrame, postcode_directory: pl.LazyFrame) -> pl.LazyFrame:
    # The rows of all a school's pupils, each placed in its council's region.
    # A council whose code changed, as Barnsley's and Sheffield's did when
    # their boundaries moved in 2024, takes the code it has in the key's
    # newest year, so it is one council throughout, and the directory, which
    # holds current codes alone, places it
    year = pl.col("time_period").str.slice(0, 4).cast(pl.Int64) + 1
    totals = schools.filter(pl.col("breakdown") == TOTAL).with_columns(year=year)
    listed = totals.select(
        "year",
        "school_urn",
        "school_name",
        la_code=pl.col("new_la_code").sort_by("year").last().over("la_name"),
        la_name="la_name",
        school_type="establishment_type_group",
        sector=pl.col("establishment_type_group").replace_strict(
            SECTORS, return_dtype=pl.String
        ),
        provisional=pl.col("version") == "provisional",
        pupils=_number(column="pupil_count").cast(pl.Int64),
        **{measure.value: _measured(measure=measure) for measure in Headline},
    )
    return listed.join(
        _regions(postcode_directory=postcode_directory), on="la_code", how="left"
    ).select(
        "year",
        "school_urn",
        "school_name",
        "la_code",
        "la_name",
        "region_code",
        "school_type",
        "sector",
        "provisional",
        "pupils",
        *Headline,
        *(
            _percentile(measure=measure).alias(percentile_of(measure=measure))
            for measure in Headline
        ),
    )


def _regions(*, postcode_directory: pl.LazyFrame) -> pl.LazyFrame:
    # Each council's region, from the directory's postcodes: a county by its
    # county's code, and a unitary authority, a metropolitan district or a
    # London borough by its district's, as the performance tables code
    # councils; each in the region holding most of its postcodes, the lowest
    # code of a tie, so a council on a region's edge counts its schools once.
    # A pseudo code, as E99999999 where a postcode is in no county, names no
    # area
    return majority_regions(
        postcode_directory=postcode_directory, columns=COUNCIL_CODES, code="la_code"
    ).filter(~pl.col("la_code").str.ends_with(PSEUDO_SUFFIX))


def _number(*, column: str) -> pl.Expr:
    # A marker is no value; any other text that is not a number fails the
    # build, as the source has written something new
    value = pl.col(column)
    return pl.when(value.is_in(MARKERS)).then(None).otherwise(value).cast(pl.Float64)


def _measured(*, measure: Headline) -> pl.Expr:
    value = _number(column=SOURCES[measure])
    return value / 100 if measure in PER_CENT else value


def _percentile(*, measure: Headline) -> pl.Expr:
    # The share of the year's ranked schools below the school, those tied
    # with it, itself among them, counted half, so 0.5 is the middle. Only a
    # mainstream school with a value is ranked, or counted
    value = pl.when(pl.col("sector") == Sector.MAINSTREAM).then(pl.col(measure))
    return (value.rank("average").over("year") - 0.5) / value.count().over("year")

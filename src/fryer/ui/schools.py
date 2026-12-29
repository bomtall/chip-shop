from dataclasses import dataclass
from itertools import pairwise
from typing import TYPE_CHECKING

import polars as pl

from fryer.derive.schools import Headline, Level, Sector, percentile_of
from fryer.store.objects import ObjectStore
from fryer.ui.house_prices import REGION_NAMES, name_of
from fryer.ui.written import percent

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from fryer.core.declaration import Key
    from fryer.ui.snapshot import Published

# What the schools dashboard works out from the two school aggregates, each
# figure from the rows readers see, never typed in. A school's percentile is
# its place among the year's state-funded mainstream schools, so it moves
# only when the school does better or worse than the others
PERCENTILES = "derived.key_stage_4_percentiles"
BY_AREA = "derived.key_stage_4_percentiles_by_area"
# The performance tables both are built from
RESULTS = "dfe.key_stage_4_school_performance"
MEASURE_NAMES: Mapping[Headline, str] = {
    Headline.ATTAINMENT8: "Attainment 8",
    Headline.PROGRESS8: "Progress 8",
    Headline.ENGMATH_5: "Grade 5 or above in English and maths",
    Headline.ENGMATH_4: "Grade 4 or above in English and maths",
}
# Schools are followed from year to year by fifths of their percentiles
FIFTHS = ("Lowest", "Second", "Middle", "Fourth", "Highest")


@dataclass(frozen=True, kw_only=True)
class SchoolInYear:
    # A school's row of the year, and how many were ranked on the measure
    name: str
    school_type: str
    sector: Sector
    council: str
    region: str | None
    provisional: bool
    pupils: int | None
    value: float | None
    percentile: float | None
    ranked: int
    # Of the year's ranked schools, those it did better than, and those it
    # did as well as besides itself; 0 of a school not ranked
    beaten: int
    tied: int


@dataclass(frozen=True, kw_only=True)
class Listed:
    # A school as its newest year lists it, as one closed since is named
    urn: int
    name: str
    council_code: str
    council: str
    region_code: str | None


@dataclass(frozen=True, kw_only=True)
class Persistence:
    # How the schools ranked in two years running kept their places
    before: int
    after: int
    schools: int
    correlation: float | None
    same_fifth: float


def newest_rows(*, root: Path, published: Published) -> pl.DataFrame:
    """Give each year's rows from the newest key that holds the year.

    A key is a version of the data set, and each holds its three latest
    years, so two keys share a year; read together they would count its
    schools twice.
    """
    objects = ObjectStore(root=root)
    taken: list[pl.DataFrame] = []
    for key in sorted(published.keys, key=_version, reverse=True):
        rows = objects.scan(content=published.keys[key]).collect()
        held = {int(year) for each in taken for year in each["year"]}
        taken.append(rows.filter(~pl.col("year").is_in(held)))
    return pl.concat(taken).sort("year")


def _version(key: Key) -> tuple[int, ...]:
    # As the data set numbers its versions, 2.0.2, so 10.0.0 is after 9.1.0
    return tuple(int(part) for part in key.split("."))


def year_label(*, year: int) -> str:
    # As the DfE writes an academic year, 2025/26 for the summer of 2026
    return f"{year - 1}/{year % 100:02d}"


def measure_text(*, measure: Headline, value: float) -> str:
    # As the performance tables write each: points to a decimal place, a
    # progress score signed to two, and a share of pupils as per cent
    match measure:
        case Headline.ATTAINMENT8:
            return f"{value:.1f}"
        case Headline.PROGRESS8:
            return f"{value:+.2f}"
        case _:
            return percent(value=value)


def council_choices(*, schools: pl.DataFrame) -> dict[str, str]:
    # By name, as the newest year names each council
    named = (
        schools.group_by("la_code")
        .agg(pl.col("la_name").sort_by("year").last())
        .sort("la_name", "la_code")
    )
    return dict(zip(named["la_name"], named["la_code"], strict=True))


def school_choices(*, schools: pl.DataFrame, council: str) -> dict[str, str]:
    # Every school the council has had in the years held, by the name of its
    # newest year; a name two schools share is told apart by their numbers
    named = (
        schools.filter(pl.col("la_code") == council)
        .group_by("school_urn")
        .agg(pl.col("school_name").sort_by("year").last())
        .sort("school_name", "school_urn")
    )
    shared = named.filter(pl.col("school_name").is_duplicated())["school_urn"]
    return {
        (f"{name} ({urn})" if urn in shared else name): str(urn)
        for urn, name in named.select("school_urn", "school_name").iter_rows()
    }


def ranked_count(*, schools: pl.DataFrame, year: int, measure: Headline) -> int:
    return _ranked_values(schools=schools, year=year, measure=measure).len()


def _ranked_values(*, schools: pl.DataFrame, year: int, measure: Headline) -> pl.Series:
    # The values of the year's schools ranked on the measure
    return schools.filter(
        pl.col("year") == year, pl.col(percentile_of(measure=measure)).is_not_null()
    )[measure]


def in_year(
    *,
    schools: pl.DataFrame,
    urn: int,
    year: int,
    measure: Headline,
    types: Mapping[str, str],
) -> SchoolInYear | None:
    # None where the school has no row of the year, as one closed or not yet
    # open has not; its type named as types names it
    rows = schools.filter(pl.col("school_urn") == urn, pl.col("year") == year)
    if rows.is_empty():
        return None
    row = rows.row(0, named=True)
    region = row["region_code"]
    value, percentile = row[measure], row[percentile_of(measure=measure)]
    ranked = _ranked_values(schools=schools, year=year, measure=measure)
    placed = percentile is not None
    return SchoolInYear(
        name=row["school_name"],
        school_type=types[row["school_type"]],
        sector=Sector(row["sector"]),
        council=row["la_name"],
        region=None if region is None else name_of(region=region),
        provisional=row["provisional"],
        pupils=row["pupils"],
        value=value,
        percentile=percentile,
        ranked=ranked.len(),
        beaten=int((ranked < value).sum()) if placed else 0,
        tied=int((ranked == value).sum()) - 1 if placed else 0,
    )


def listed(*, schools: pl.DataFrame, urn: int) -> Listed:
    newest = (
        schools.filter(pl.col("school_urn") == urn).sort("year").row(-1, named=True)
    )
    return Listed(
        urn=urn,
        name=newest["school_name"],
        council_code=newest["la_code"],
        council=newest["la_name"],
        region_code=newest["region_code"],
    )


def path_series(*, school: Listed) -> list[str]:
    # The school, then its council's median and its region's
    return [school.name, *_medians_named(school=school).values()]


def _medians_named(*, school: Listed) -> dict[str, str]:
    # Each area the school's newest year places it in, by its code, named as
    # its median is in a chart; a council in no region has no region's
    named = {school.council_code: f"{school.council}, median"}
    if school.region_code is not None:
        named[school.region_code] = f"{name_of(region=school.region_code)}, median"
    return named


def school_path(
    *, schools: pl.DataFrame, by_area: pl.DataFrame, school: Listed, measure: Headline
) -> pl.DataFrame:
    # The school's percentile each year it was ranked, beside the medians of
    # its council's schools and its region's, each year either was ranked
    own = schools.filter(pl.col("school_urn") == school.urn).select(
        "year", series=pl.lit(school.name), percentile=percentile_of(measure=measure)
    )
    named = _medians_named(school=school)
    medians = by_area.filter(
        pl.col("area_code").is_in(list(named)), pl.col("measure") == measure
    ).select(
        "year",
        series=pl.col("area_code").replace_strict(named),
        percentile="median_percentile",
    )
    return pl.concat([own, medians]).drop_nulls("percentile").sort("year", "series")


def regional_medians(
    *, by_area: pl.DataFrame, year: int, measure: Headline
) -> pl.DataFrame:
    # Every region's median percentile of the year, by its code, as a map
    # shades them, and named
    return (
        by_area.filter(
            pl.col("level") == Level.REGION,
            pl.col("year") == year,
            pl.col("measure") == measure,
        )
        .select(
            code="area_code",
            region=pl.col("area_code").replace(REGION_NAMES),
            median="median_percentile",
            schools="schools",
        )
        .sort("code")
    )


def council_medians(
    *,
    schools: pl.DataFrame,
    by_area: pl.DataFrame,
    year: int,
    measure: Headline,
    region: str | None,
) -> pl.DataFrame:
    # The councils of a region, highest median first; of every region where
    # the school's council is placed in none
    councils = schools.filter(pl.col("year") == year).select(
        area_code="la_code", council="la_name", region_code="region_code"
    )
    if region is not None:
        councils = councils.filter(pl.col("region_code") == region)
    return (
        by_area.filter(
            pl.col("level") == Level.LOCAL_AUTHORITY,
            pl.col("year") == year,
            pl.col("measure") == measure,
        )
        .join(councils.unique(), on="area_code")
        .select("council", median="median_percentile", schools="schools")
        .sort("median", "council", descending=[True, False])
    )


def persistence(*, schools: pl.DataFrame, measure: Headline) -> list[Persistence]:
    # Each pair of years running in which the measure was ranked, of the
    # schools ranked in both
    years = _ranked_years(schools=schools, measure=measure)
    return [
        _kept(schools=schools, measure=measure, before=before, after=after)
        for before, after in pairwise(years)
        if after == before + 1
    ]


def _kept(
    *, schools: pl.DataFrame, measure: Headline, before: int, after: int
) -> Persistence:
    both = _both(schools=schools, measure=measure, before=before, after=after)
    correlation, same = both.select(
        pl.corr("before", "after").alias("correlation"),
        (_fifth(column="before") == _fifth(column="after")).mean().alias("same"),
    ).row(0)
    return Persistence(
        before=before,
        after=after,
        schools=both.height,
        # None of fewer than two schools, which have no correlation
        correlation=correlation if both.height > 1 else None,
        same_fifth=same,
    )


def transitions(
    *, schools: pl.DataFrame, measure: Headline, before: int, after: int
) -> pl.DataFrame:
    # Of the schools in each fifth one year, the share in each fifth the
    # next, a column a fifth; null for a fifth that held no school
    both = _both(schools=schools, measure=measure, before=before, after=after)
    counted = both.group_by(
        fifth_before=_fifth(column="before"), fifth_after=_fifth(column="after")
    ).len()
    counts = {
        (was, now): count
        for was, now, count in counted.select(
            "fifth_before", "fifth_after", "len"
        ).iter_rows()
    }
    shares: dict[str, list[float | None]] = {name: [] for name in FIFTHS}
    for was in range(len(FIFTHS)):
        total = sum(counts.get((was, now), 0) for now in range(len(FIFTHS)))
        for now, name in enumerate(FIFTHS):
            shares[name].append(counts.get((was, now), 0) / total if total else None)
    return pl.DataFrame(
        {"fifth": list(FIFTHS), **shares},
        schema={"fifth": pl.String, **dict.fromkeys(FIFTHS, pl.Float64)},
    )


def _both(
    *, schools: pl.DataFrame, measure: Headline, before: int, after: int
) -> pl.DataFrame:
    column = percentile_of(measure=measure)

    def ranked(*, year: int, name: str) -> pl.DataFrame:
        return (
            schools.filter(pl.col("year") == year)
            .select("school_urn", pl.col(column).alias(name))
            .drop_nulls(name)
        )

    return ranked(year=before, name="before").join(
        ranked(year=after, name="after"), on="school_urn"
    )


def _fifth(*, column: str) -> pl.Expr:
    # 0 for the lowest fifth, to 4 for the highest; a percentile is never 1,
    # as it counts the school itself half
    return (pl.col(column) * len(FIFTHS)).floor().cast(pl.Int64)


def _ranked_years(*, schools: pl.DataFrame, measure: Headline) -> list[int]:
    return sorted(
        schools.filter(pl.col(percentile_of(measure=measure)).is_not_null())["year"]
        .unique()
        .to_list()
    )


def years_without(*, schools: pl.DataFrame, measure: Headline) -> list[int]:
    # The years held in which no school was ranked on the measure, as no
    # Progress 8 is published for some
    ranked = set(_ranked_years(schools=schools, measure=measure))
    return sorted(set(schools["year"].unique()) - ranked)


def provisional_years(*, schools: pl.DataFrame) -> list[int]:
    return sorted(schools.filter(pl.col("provisional"))["year"].unique().to_list())


def sector_counts(*, schools: pl.DataFrame, year: int) -> dict[Sector, int]:
    counted = schools.filter(pl.col("year") == year).group_by("sector").len()
    found = dict(zip(counted["sector"], counted["len"], strict=True))
    return {sector: found.get(sector, 0) for sector in Sector}


def unranked_mainstream(*, schools: pl.DataFrame, year: int, measure: Headline) -> int:
    # Mainstream schools of the year with no value of the measure: held back,
    # of low reliability or not applicable, as the tables mark them
    return schools.filter(
        pl.col("year") == year,
        pl.col("sector") == Sector.MAINSTREAM,
        pl.col(measure).is_null(),
    ).height

from dataclasses import dataclass
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.derive.schools import Headline, Level, Sector
from fryer.run.build import digits_of
from fryer.store.disk import DiskStore
from fryer.store.lookup import ACCESS_CLASS
from fryer.ui import schools as ranks
from fryer.ui.snapshot import Published
from tests.examples.golden import declared_table

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

NORTH = "E12000001"
COUNTY, BOROUGH = "E10999001", "E09999001"
TYPES = {"community_school": "Community school"}
# The years the schools below are of, as a version of the data set holds three
FIRST, MIDDLE, NEWEST = 2024, 2025, 2026


@dataclass(frozen=True, kw_only=True)
class Row:
    year: int
    urn: int
    percentile: float | None
    name: str = "Example School"
    council: str = COUNTY
    council_name: str = "Example County"
    region: str | None = NORTH
    sector: Sector = Sector.MAINSTREAM
    provisional: bool = False
    pupils: int | None = 100


def _schools(*, rows: Sequence[Row]) -> pl.DataFrame:
    # Attainment 8 alone ranked, as each row gives it; every other measure
    # unpublished, as Progress 8 is in some years
    return pl.DataFrame(
        {
            "year": [row.year for row in rows],
            "school_urn": [row.urn for row in rows],
            "school_name": [f"{row.name} {row.urn}" for row in rows],
            "la_code": [row.council for row in rows],
            "la_name": [row.council_name for row in rows],
            "region_code": [row.region for row in rows],
            "school_type": ["community_school" for _ in rows],
            "sector": [row.sector.value for row in rows],
            "provisional": [row.provisional for row in rows],
            "pupils": [row.pupils for row in rows],
            **{
                measure.value: [
                    None
                    if row.percentile is None or measure != Headline.ATTAINMENT8
                    else 40 + row.percentile * 20
                    for row in rows
                ]
                for measure in Headline
            },
            **{
                ranks.percentile_of(measure=measure): [
                    row.percentile if measure == Headline.ATTAINMENT8 else None
                    for row in rows
                ]
                for measure in Headline
            },
        },
        schema_overrides={
            "region_code": pl.String,
            "pupils": pl.Int64,
            **dict.fromkeys(
                [
                    *Headline,
                    *(ranks.percentile_of(measure=measure) for measure in Headline),
                ],
                pl.Float64,
            ),
        },
    )


@dataclass(frozen=True, kw_only=True)
class Median:
    year: int
    level: Level
    code: str
    median: float


def _areas(*, rows: Sequence[Median], measure: Headline) -> pl.DataFrame:
    # Three schools ranked in each area
    return pl.DataFrame(
        {
            "year": [row.year for row in rows],
            "level": [row.level.value for row in rows],
            "area_code": [row.code for row in rows],
            "measure": [measure.value for _ in rows],
            "schools": [3 for _ in rows],
            "median_percentile": [row.median for row in rows],
        }
    )


# Three years of two schools: one ranked each year, one only in two, the
# second of them in a borough in no region
SCHOOLS = _schools(
    rows=[
        Row(year=2024, urn=1, percentile=0.75),
        Row(year=2025, urn=1, percentile=0.75),
        Row(year=2026, urn=1, percentile=0.25, provisional=True, pupils=None),
        Row(year=2024, urn=2, percentile=0.25),
        Row(year=2025, urn=2, percentile=0.25),
        Row(
            year=2026,
            urn=2,
            percentile=None,
            provisional=True,
            council=BOROUGH,
            council_name="Example Borough",
            region=None,
        ),
        Row(year=2026, urn=3, percentile=None, sector=Sector.SPECIAL),
    ]
)
AREAS = _areas(
    rows=[
        Median(year=2025, level=Level.LOCAL_AUTHORITY, code=COUNTY, median=0.5),
        Median(year=2026, level=Level.LOCAL_AUTHORITY, code=COUNTY, median=0.25),
        Median(year=2026, level=Level.REGION, code=NORTH, median=0.4),
        Median(year=2026, level=Level.REGION, code="E12000007", median=0.7),
    ],
    measure=Headline.ATTAINMENT8,
)


def test_each_year_is_read_from_the_newest_version_holding_it(tmp_path: Path) -> None:
    # Ordered by their numbers, as 10.0.0 sorts before 9.1.0 as text
    store = DiskStore(location=tmp_path)
    older = SCHOOLS.filter(pl.col("year") < NEWEST)
    newer = SCHOOLS.filter(pl.col("year") > FIRST).with_columns(
        pl.col("school_name") + " renamed"
    )
    digits = digits_of(table=declared_table(asset=ranks.PERCENTILES))
    keys = {
        key: store.put_table(
            table=frame.lazy(), primary_key=("year", "school_urn"), digits=digits
        )
        for key, frame in (("9.1.0", older), ("10.0.0", newer))
    }
    published = Published(
        asset=ranks.PERCENTILES,
        keys=keys,
        frame=older.lazy(),
        built_from={},
        built_with={},
    )

    rows = ranks.newest_rows(root=tmp_path / ACCESS_CLASS, published=published)

    assert rows.group_by("year").len().sort("year").rows() == [
        (2024, 2),
        (2025, 2),
        (2026, 3),
    ]
    renamed = rows.filter(pl.col("school_name").str.ends_with(" renamed"))
    assert sorted(set(renamed["year"])) == [2025, 2026]


def test_an_academic_year_is_written_as_the_dfe_writes_it() -> None:
    assert ranks.year_label(year=2026) == "2025/26"
    assert ranks.year_label(year=2000) == "1999/00"


@pytest.mark.parametrize(
    ("measure", "value", "written"),
    [
        (Headline.ATTAINMENT8, 46.25, "46.2"),
        (Headline.PROGRESS8, 0.3, "+0.30"),
        (Headline.PROGRESS8, -0.255, "-0.26"),
        (Headline.ENGMATH_5, 0.463, "46.3%"),
    ],
)
def test_each_measure_is_written_as_the_tables_write_it(
    measure: Headline, value: float, written: str
) -> None:
    assert ranks.measure_text(measure=measure, value=value) == written


def test_councils_are_offered_by_their_newest_names() -> None:
    renamed = SCHOOLS.with_columns(
        la_name=pl.when(pl.col("year") == NEWEST, pl.col("la_code") == COUNTY)
        .then(pl.lit("Example County renamed"))
        .otherwise("la_name")
    )

    assert ranks.council_choices(schools=renamed) == {
        "Example Borough": BOROUGH,
        "Example County renamed": COUNTY,
    }


def test_two_schools_of_one_name_are_told_apart_by_their_numbers() -> None:
    named = SCHOOLS.with_columns(school_name=pl.lit("Example School"))

    assert ranks.school_choices(schools=named, council=COUNTY) == {
        "Example School (1)": "1",
        "Example School (2)": "2",
        "Example School (3)": "3",
    }
    assert ranks.school_choices(schools=SCHOOLS, council=BOROUGH) == {
        "Example School 2": "2"
    }


def test_a_school_s_year_says_where_it_ranked_among_how_many() -> None:
    found = ranks.in_year(
        schools=SCHOOLS,
        urn=1,
        year=2026,
        measure=Headline.ATTAINMENT8,
        types=TYPES,
    )

    assert found == ranks.SchoolInYear(
        name="Example School 1",
        school_type="Community school",
        sector=Sector.MAINSTREAM,
        council="Example County",
        region="North East",
        provisional=True,
        pupils=None,
        value=45.0,
        percentile=0.25,
        ranked=1,
        beaten=0,
        tied=0,
    )


def test_a_school_s_year_counts_the_schools_it_did_better_than_and_as_well_as() -> None:
    # Its percentile counts a tie and the school itself half, so the schools
    # it did better than are counted besides; a school not ranked has none
    level = SCHOOLS.with_columns(
        pl.when(pl.col("year") == FIRST)
        .then(pl.lit(50.0))
        .otherwise(pl.col(Headline.ATTAINMENT8))
        .alias(Headline.ATTAINMENT8)
    )

    ahead = _found(schools=SCHOOLS, urn=1, year=FIRST)
    tied = _found(schools=level, urn=1, year=FIRST)
    unranked = _found(schools=SCHOOLS, urn=3, year=NEWEST)

    assert (ahead.ranked, ahead.beaten, ahead.tied) == (2, 1, 0)
    assert (tied.ranked, tied.beaten, tied.tied) == (2, 0, 1)
    assert (unranked.beaten, unranked.tied) == (0, 0)


def _found(*, schools: pl.DataFrame, urn: int, year: int) -> ranks.SchoolInYear:
    found = ranks.in_year(
        schools=schools, urn=urn, year=year, measure=Headline.ATTAINMENT8, types=TYPES
    )
    assert found is not None
    return found


def test_a_school_with_no_row_of_the_year_has_none() -> None:
    found = ranks.in_year(
        schools=SCHOOLS, urn=3, year=2024, measure=Headline.ATTAINMENT8, types=TYPES
    )

    assert found is None


def test_a_school_s_path_is_set_beside_its_council_s_and_region_s_medians() -> None:
    school = ranks.listed(schools=SCHOOLS, urn=1)

    path = ranks.school_path(
        schools=SCHOOLS, by_area=AREAS, school=school, measure=Headline.ATTAINMENT8
    )

    assert ranks.path_series(school=school) == [
        "Example School 1",
        "Example County, median",
        "North East, median",
    ]
    assert path.rows() == [
        (2024, "Example School 1", 0.75),
        (2025, "Example County, median", 0.5),
        (2025, "Example School 1", 0.75),
        (2026, "Example County, median", 0.25),
        (2026, "Example School 1", 0.25),
        (2026, "North East, median", 0.4),
    ]


def test_a_school_whose_council_is_in_no_region_has_no_region_s_median() -> None:
    # Its newest year places it, so the borough it moved to
    school = ranks.listed(schools=SCHOOLS, urn=2)

    assert school.council_code == BOROUGH
    assert ranks.path_series(school=school) == [
        "Example School 2",
        "Example Borough, median",
    ]


def test_regions_are_named_and_councils_listed_with_their_region() -> None:
    regions = ranks.regional_medians(
        by_area=AREAS, year=2026, measure=Headline.ATTAINMENT8
    )
    councils = ranks.council_medians(
        schools=SCHOOLS,
        by_area=AREAS,
        year=2026,
        measure=Headline.ATTAINMENT8,
        region=NORTH,
    )

    assert regions.rows() == [
        ("E12000001", "North East", 0.4, 3),
        ("E12000007", "London", 0.7, 3),
    ]
    assert councils.rows() == [("Example County", 0.25, 3)]


def test_a_school_in_no_region_is_beside_every_council() -> None:
    every = _areas(
        rows=[
            Median(year=2026, level=Level.LOCAL_AUTHORITY, code=COUNTY, median=0.25),
            Median(year=2026, level=Level.LOCAL_AUTHORITY, code=BOROUGH, median=0.75),
        ],
        measure=Headline.ATTAINMENT8,
    )

    councils = ranks.council_medians(
        schools=SCHOOLS,
        by_area=every,
        year=2026,
        measure=Headline.ATTAINMENT8,
        region=None,
    )

    assert councils["council"].to_list() == ["Example Borough", "Example County"]


def test_ranks_are_followed_through_each_pair_of_years_running() -> None:
    kept = ranks.persistence(schools=SCHOOLS, measure=Headline.ATTAINMENT8)

    assert kept == [
        ranks.Persistence(
            before=2024, after=2025, schools=2, correlation=1.0, same_fifth=1.0
        ),
        # The second school was not ranked in 2026, so one school alone
        ranks.Persistence(
            before=2025, after=2026, schools=1, correlation=None, same_fifth=0.0
        ),
    ]


def test_years_not_running_are_not_followed() -> None:
    gap = SCHOOLS.filter(pl.col("year") != MIDDLE)

    assert ranks.persistence(schools=gap, measure=Headline.ATTAINMENT8) == []
    assert ranks.persistence(schools=SCHOOLS, measure=Headline.PROGRESS8) == []


def test_the_schools_of_each_fifth_are_shared_out_among_the_next_year_s() -> None:
    shares = ranks.transitions(
        schools=SCHOOLS, measure=Headline.ATTAINMENT8, before=2025, after=2026
    )

    assert shares.columns == ["fifth", *ranks.FIFTHS]
    assert shares.rows() == [
        ("Lowest", None, None, None, None, None),
        ("Second", None, None, None, None, None),
        ("Middle", None, None, None, None, None),
        ("Fourth", 0.0, 1.0, 0.0, 0.0, 0.0),
        ("Highest", None, None, None, None, None),
    ]


def test_what_a_year_lacks_is_counted() -> None:
    assert ranks.years_without(schools=SCHOOLS, measure=Headline.ATTAINMENT8) == []
    assert ranks.years_without(schools=SCHOOLS, measure=Headline.PROGRESS8) == [
        2024,
        2025,
        2026,
    ]
    assert ranks.provisional_years(schools=SCHOOLS) == [2026]
    assert ranks.sector_counts(schools=SCHOOLS, year=2026) == {
        Sector.MAINSTREAM: 2,
        Sector.SPECIAL: 1,
        Sector.INDEPENDENT: 0,
    }
    assert (
        ranks.unranked_mainstream(
            schools=SCHOOLS, year=2026, measure=Headline.ATTAINMENT8
        )
        == 1
    )
    assert ranks.ranked_count(
        schools=SCHOOLS, year=FIRST, measure=Headline.ATTAINMENT8
    ) == len(SCHOOLS.filter(pl.col("year") == FIRST))

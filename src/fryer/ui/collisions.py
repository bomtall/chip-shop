from dataclasses import dataclass
from enum import StrEnum, auto
from typing import TYPE_CHECKING

import polars as pl

from fryer.derive.collisions import FATAL, UNKNOWN
from fryer.ui.regions import GREAT_BRITAIN, REGION_NAMES, in_region

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from fryer.ui.snapshot import Published

# What the road collisions dashboard works out from the collision aggregates,
# each figure from the rows readers see, never typed in. Severity compared
# across years or regions is DfT's adjusted severity: since 2016 most police
# forces have moved to recording each injury, as CRASH does, rather than
# judging the collision's severity, and record more collisions as serious
# for it. Fatal collisions, a death within 30 days, are recorded alike by
# every force, so the comparisons of circumstances are of them
BY_CIRCUMSTANCE = "derived.road_collisions_by_circumstance"
BY_REGION = "derived.road_collisions_by_region"
AGGREGATES = (BY_CIRCUMSTANCE, BY_REGION)
# The collisions both count, whose versions say whether they count the same
ROAD_COLLISIONS = "dft.road_collisions"
SERIOUS = "serious"
# The severities each month is drawn as, adjusted
FATAL_OR_SERIOUS, SLIGHT = "Fatal or serious", "Slight"
RECORDED, ADJUSTED = "As recorded", "Adjusted"
WEEKEND = ("saturday", "sunday")
WEEKDAYS, WEEKENDS = "Weekdays", "Weekends"
# Each hour a collision began in, by the clock's 24, as a chart labels it,
# midnight first
HOURS: Mapping[int, str] = {hour: f"{hour:02d}" for hour in range(24)}
# The speed limits of Great Britain's roads, in miles an hour, as the
# aggregate writes them and as a chart labels them, slowest first
LIMITS: Mapping[str, str] = {
    limit: f"{limit} mph" for limit in ("20", "30", "40", "50", "60", "70")
}
NOON = 12
# A share of fewer collisions is left out of a chart, as a handful of deaths
# would decide it
FEWEST = 100


@dataclass(frozen=True, kw_only=True)
class Hours:
    # The hours of the day a collision began in, the first and the last, by
    # the clock's 24
    first: int
    last: int

    @property
    def starts(self) -> str:
        return clock_text(hour=self.first)

    @property
    def ends(self) -> str:
        # As the last hour ends
        return clock_text(hour=self.last + 1)

    @property
    def held(self) -> pl.Expr:
        return pl.col("hour").is_between(self.first, self.last)


def clock_text(*, hour: int) -> str:
    # As people say an hour on the clock: midnight, 5am, noon, 7pm
    of_day = hour % len(HOURS)
    if of_day == 0:
        return "midnight"
    if of_day == NOON:
        return "noon"
    return f"{of_day % NOON}{'am' if of_day < NOON else 'pm'}"


# Night is the small hours, and day the working hours, each by the hour a
# collision began in
NIGHT, DAY = Hours(first=0, last=4), Hours(first=7, last=18)


@dataclass(frozen=True, kw_only=True)
class Grouping:
    # The values of one circumstance compared, by the series each is drawn
    # as; any other value is left out
    column: str
    series: Mapping[str, str]


LIGHT = Grouping(
    column="light_conditions",
    series={
        "daylight": "Daylight",
        "darkness_lights_lit": "Dark, lights lit",
        "darkness_no_lighting": "Dark, no lighting",
    },
)
AREA = Grouping(
    column="urban_or_rural_area", series={"urban": "Urban", "rural": "Rural"}
)


@dataclass(frozen=True, kw_only=True, eq=False)
class Comparison:
    # Collisions in one circumstance against those in another, compared on
    # all roads and on like roads, the columns held hold the same. Each is
    # itself alone, as expressions do not compare as values
    name: str
    exposed: pl.Expr
    unexposed: pl.Expr
    held: tuple[str, ...]
    held_text: str


_ROADS = ("speed_limit", "urban_or_rural_area")
_ROADS_TEXT = "the same speed limit and area"
_LIGHT = pl.col(LIGHT.column)
NIGHT_AGAINST_DAY = Comparison(
    name=(
        f"Night, {NIGHT.starts} to {NIGHT.ends}, against day, {DAY.starts} to"
        f" {DAY.ends}"
    ),
    exposed=NIGHT.held,
    unexposed=DAY.held,
    held=_ROADS,
    held_text=_ROADS_TEXT,
)
COMPARISONS = (
    NIGHT_AGAINST_DAY,
    Comparison(
        name="Dark against daylight",
        exposed=_LIGHT.str.starts_with("darkness"),
        unexposed=_LIGHT == "daylight",
        held=_ROADS,
        held_text=_ROADS_TEXT,
    ),
    Comparison(
        name="Dark with no lighting against dark with lights lit",
        exposed=_LIGHT == "darkness_no_lighting",
        unexposed=_LIGHT == "darkness_lights_lit",
        held=_ROADS,
        held_text=_ROADS_TEXT,
    ),
    Comparison(
        name="Rural against urban",
        exposed=pl.col(AREA.column) == "rural",
        unexposed=pl.col(AREA.column) == "urban",
        held=("speed_limit", LIGHT.column),
        held_text="the same speed limit and light",
    ),
)


@dataclass(frozen=True, kw_only=True)
class YearInNumbers:
    year: int
    collisions: int
    casualties: int
    fatal: int
    # Fatal or serious as the police recorded them, and as DfT adjusts them
    recorded: int
    adjusted: float
    # The adjusted share of the year before, where it is published
    share_before: float | None

    @property
    def share(self) -> float:
        return self.adjusted / self.collisions


@dataclass(frozen=True, kw_only=True)
class Ratios:
    # A comparison's fatal shares, and the ratio of the first to the second,
    # on all roads and like for like; None where either side has no
    # collisions
    comparison: Comparison
    exposed_share: float | None
    unexposed_share: float | None
    all_roads: float | None
    like_for_like: float | None


def _severities() -> tuple[pl.Expr, ...]:
    # A group's collisions, those fatal, those fatal or serious as recorded,
    # and as adjusted
    counted, severity = pl.col("collisions"), pl.col("collision_severity")
    return (
        counted.sum().alias("collisions"),
        counted.filter(severity == FATAL).sum().alias("fatal"),
        counted.filter(severity.is_in([FATAL, SERIOUS])).sum().alias("recorded"),
        pl.col("fatal_or_serious_adjusted").sum().alias("adjusted"),
    )


def yearly(*, by_region: pl.LazyFrame, region: str) -> pl.DataFrame:
    return (
        in_region(frame=by_region, region=region, whole=GREAT_BRITAIN)
        .group_by(year=pl.col("month").dt.year().cast(pl.Int64))
        .agg(*_severities(), pl.col("casualties").sum())
        .sort("year")
        .collect()
    )


def in_numbers(
    *, by_region: pl.LazyFrame, region: str, year: int
) -> YearInNumbers | None:
    # None for a year without collisions in the region
    years = {
        row["year"]: row
        for row in yearly(by_region=by_region, region=region).iter_rows(named=True)
    }
    if year not in years:
        return None
    of_year, before = years[year], years.get(year - 1)
    return YearInNumbers(
        year=year,
        collisions=of_year["collisions"],
        casualties=of_year["casualties"],
        fatal=of_year["fatal"],
        recorded=of_year["recorded"],
        adjusted=of_year["adjusted"],
        share_before=None
        if before is None
        else before["adjusted"] / before["collisions"],
    )


class Alike(StrEnum):
    # Whether the two aggregates' keys of a year count the same collisions,
    # so one's figures can be set against the other's: both are published
    # and were built from one version of the year's collisions; one is not
    # published, as a check may hold it; or both are, but from two versions,
    # as when a check holds the newest of one, and the two differ by the
    # revision as much as by anything counted
    ALIKE = auto()
    UNPUBLISHED = auto()
    APART = auto()


def alike(*, by_circumstance: Published, by_region: Published, year: int) -> Alike:
    key = str(year)
    if key not in by_circumstance.keys or key not in by_region.keys:
        return Alike.UNPUBLISHED
    versions = {
        aggregate.built_with.get(key, {}).get(ROAD_COLLISIONS)
        for aggregate in (by_circumstance, by_region)
    }
    return Alike.ALIKE if len(versions) == 1 else Alike.APART


def unplaced(
    *, by_circumstance: pl.LazyFrame, by_region: pl.LazyFrame, year: int
) -> int:
    # The collisions of the year counted in no region, as the circumstances
    # count every one; only of a year whose keys are alike
    every, placed = (
        frame.filter(when).select(pl.col("collisions").sum()).collect().item()
        for frame, when in (
            (by_circumstance, pl.col("year") == year),
            (by_region, pl.col("month").dt.year() == year),
        )
    )
    return every - placed


def monthly(*, by_region: pl.LazyFrame, region: str) -> pl.DataFrame:
    # Each month's collisions, fatal or serious and slight, as adjusted
    return (
        in_region(frame=by_region, region=region, whole=GREAT_BRITAIN)
        .group_by("month")
        .agg(
            pl.col("fatal_or_serious_adjusted").sum().alias(FATAL_OR_SERIOUS),
            (
                pl.col("collisions").sum() - pl.col("fatal_or_serious_adjusted").sum()
            ).alias(SLIGHT),
        )
        .unpivot(index="month", variable_name="series", value_name="collisions")
        .sort("month", "series")
        .collect()
    )


def yearly_shares(*, by_region: pl.LazyFrame, region: str) -> pl.DataFrame:
    # The share of each year's collisions fatal or serious, as recorded and
    # as adjusted, whose gap is the reporting change
    counted = yearly(by_region=by_region, region=region)
    return (
        counted.select(
            "year",
            (pl.col("recorded") / pl.col("collisions")).alias(RECORDED),
            (pl.col("adjusted") / pl.col("collisions")).alias(ADJUSTED),
        )
        .unpivot(index="year", variable_name="series", value_name="share")
        .sort("year", "series")
    )


def regional_shares(*, by_region: pl.LazyFrame, year: int) -> pl.DataFrame:
    # Every region's adjusted share of the year, by its code, as a map shades
    # them, and named, a region the names lack by its code
    return (
        by_region.filter(pl.col("month").dt.year() == year)
        .group_by(code="region_code")
        .agg(*_severities())
        .select(
            "code",
            region=pl.col("code").replace(REGION_NAMES),
            collisions="collisions",
            share=pl.col("adjusted") / pl.col("collisions"),
        )
        .sort("code")
        .collect()
    )


def _fatal_shares(*, rows: pl.LazyFrame, by: Sequence[pl.Expr]) -> pl.DataFrame:
    # The share of each group's collisions that were fatal, a group of too
    # few left out
    return (
        rows.group_by(*by)
        .agg(*_severities())
        .filter(pl.col("collisions") >= FEWEST)
        .with_columns(share=pl.col("fatal") / pl.col("collisions"))
        .collect()
    )


def hourly(*, by_circumstance: pl.LazyFrame) -> pl.DataFrame:
    # Each hour's fatal share, on weekdays and at weekends
    shares = _fatal_shares(
        rows=by_circumstance,
        by=(
            pl.col("hour"),
            pl.when(pl.col("day_of_week").is_in(WEEKEND))
            .then(pl.lit(WEEKENDS))
            .otherwise(pl.lit(WEEKDAYS))
            .alias("series"),
        ),
    )
    return shares.sort("hour", "series").select(
        category=pl.col("hour").replace_strict(HOURS),
        series="series",
        collisions="collisions",
        fatal="fatal",
        share="share",
    )


def years_of(*, by_circumstance: pl.LazyFrame) -> tuple[int, ...]:
    # The years counted, oldest first
    held = by_circumstance.select(pl.col("year").unique().sort()).collect()
    return tuple(held["year"])


def by_speed_limit(
    *, by_circumstance: pl.LazyFrame, grouping: Grouping
) -> pl.DataFrame:
    # Each speed limit's fatal share, apart for each value of the grouping,
    # so a fast road is compared with a fast road
    column = pl.col(grouping.column)
    rows = by_circumstance.filter(
        column.is_in(list(grouping.series)), pl.col("speed_limit").is_in(list(LIMITS))
    )
    shares = _fatal_shares(
        rows=rows,
        by=(
            pl.col("speed_limit"),
            column.replace_strict(grouping.series).alias("series"),
        ),
    )
    return shares.sort(pl.col("speed_limit").cast(pl.Int64), "series").select(
        category=pl.col("speed_limit").replace_strict(LIMITS),
        series="series",
        collisions="collisions",
        fatal="fatal",
        share="share",
    )


def ratios(*, by_circumstance: pl.LazyFrame, comparison: Comparison) -> Ratios:
    # The fatal shares of either side on all roads, and their ratio, then
    # pooled over groups of like roads, Mantel and Haenszel's, so a
    # difference the roads explain is not put down to the circumstance
    fatal = pl.col("collision_severity") == FATAL
    counted = pl.col("collisions")
    known = pl.all_horizontal(
        pl.lit(value=True), *(pl.col(each) != UNKNOWN for each in comparison.held)
    )
    sides = (
        by_circumstance.filter(known)
        .group_by(pl.lit(0).alias("pooled"), *comparison.held)
        .agg(
            exposed_fatal=counted.filter(comparison.exposed & fatal).sum(),
            exposed=counted.filter(comparison.exposed).sum(),
            unexposed_fatal=counted.filter(comparison.unexposed & fatal).sum(),
            unexposed=counted.filter(comparison.unexposed).sum(),
        )
        .collect()
    )
    whole = sides.select(pl.exclude("pooled", *comparison.held).sum())
    totals = whole.row(0, named=True)
    return Ratios(
        comparison=comparison,
        exposed_share=_share(part=totals["exposed_fatal"], whole=totals["exposed"]),
        unexposed_share=_share(
            part=totals["unexposed_fatal"], whole=totals["unexposed"]
        ),
        all_roads=_pooled(sides=whole),
        like_for_like=_pooled(sides=sides),
    )


def _pooled(*, sides: pl.DataFrame) -> float | None:
    # Mantel and Haenszel's ratio of the fatal shares, pooled over the groups;
    # of one group, the ratio of its two shares. None where either side has
    # no collisions, or the second no fatal ones
    both = pl.col("exposed") + pl.col("unexposed")
    top, bottom = (
        sides.filter(both > 0)
        .select(
            (pl.col("exposed_fatal") * pl.col("unexposed") / both).sum(),
            (pl.col("unexposed_fatal") * pl.col("exposed") / both).sum(),
        )
        .row(0)
    )
    return top / bottom if bottom else None


def _share(*, part: int, whole: int) -> float | None:
    return part / whole if whole else None

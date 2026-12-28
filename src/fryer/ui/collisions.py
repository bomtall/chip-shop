from dataclasses import dataclass
from typing import TYPE_CHECKING

import polars as pl

from fryer.derive.collisions import UNKNOWN
from fryer.ui.house_prices import REGION_NAMES

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

# What the road collisions dashboard works out from the collision aggregates,
# each figure from the rows readers see, never typed in. Severity compared
# across years or regions is DfT's adjusted severity: since 2016 most police
# forces have moved to recording each injury, as CRASH does, rather than
# judging the collision's severity, and record more collisions as serious
# for it. Fatal collisions, a death within 30 days, are recorded alike by
# every force, so the comparisons of circumstances are of them
BY_CIRCUMSTANCE = "derived.road_collisions_by_circumstance"
BY_REGION = "derived.road_collisions_by_region"
# Great Britain, by the code the ONS gives it, as every region together
GREAT_BRITAIN = "K03000001"
NAMES: Mapping[str, str] = {GREAT_BRITAIN: "Great Britain", **REGION_NAMES}
FATAL, SERIOUS = "fatal", "serious"
# The severities each month is drawn as, adjusted
FATAL_OR_SERIOUS, SLIGHT = "Fatal or serious", "Slight"
RECORDED, ADJUSTED = "As recorded", "Adjusted"
WEEKEND = ("saturday", "sunday")
WEEKDAYS, WEEKENDS = "Weekdays", "Weekends"
# The speed limits of Great Britain's roads, in miles an hour, as the
# aggregate writes them, slowest first
LIMITS = ("20", "30", "40", "50", "60", "70")
# A share of fewer collisions is left out of a chart, as a handful of deaths
# would decide it
FEWEST = 100
# Night is the small hours, midnight to 5am, and day 7am to 7pm, each by the
# hour a collision began in
NIGHT_ENDS, DAY_STARTS, DAY_ENDS = 5, 7, 18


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
    # Collisions in one circumstance against those in another, compared as
    # recorded and on like roads, the columns held hold the same. Each is
    # itself alone, as expressions do not compare as values
    name: str
    exposed: pl.Expr
    unexposed: pl.Expr
    held: tuple[str, ...]
    held_text: str


_ROADS = ("speed_limit", "urban_or_rural_area")
_ROADS_TEXT = "the same speed limit and area"
_HOUR = pl.col("hour")
_LIGHT = pl.col(LIGHT.column)
NIGHT_AGAINST_DAY = Comparison(
    name="Night, midnight to 5am, against day, 7am to 7pm",
    exposed=_HOUR < NIGHT_ENDS,
    unexposed=_HOUR.is_between(DAY_STARTS, DAY_ENDS),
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
    # A comparison's fatal shares, its ratio as recorded and like for like;
    # None where either side has no collisions
    comparison: Comparison
    exposed_share: float | None
    unexposed_share: float | None
    recorded: float | None
    like_for_like: float | None


def name_of(*, region: str) -> str:
    # A region the names lack, as a synthetic example's, is shown by its code
    return NAMES.get(region, region)


def region_choices(*, regions: Iterable[str]) -> dict[str, str]:
    # By name, Great Britain first and the rest in the order of their codes
    codes = [GREAT_BRITAIN, *sorted(set(regions) - {GREAT_BRITAIN})]
    return {name_of(region=code): code for code in codes}


def in_region(*, by_region: pl.LazyFrame, region: str) -> pl.LazyFrame:
    if region == GREAT_BRITAIN:
        return by_region
    return by_region.filter(pl.col("region_code") == region)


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
        in_region(by_region=by_region, region=region)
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


def unplaced(
    *, by_circumstance: pl.LazyFrame, by_region: pl.LazyFrame, year: int
) -> int:
    # The collisions of the year counted in no region, as the circumstances
    # count every one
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
        in_region(by_region=by_region, region=region)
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
            region=pl.col("code").replace(NAMES),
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
        category=pl.col("hour").cast(pl.String).str.zfill(2),
        series="series",
        collisions="collisions",
        fatal="fatal",
        share="share",
    )


def years_of(*, by_circumstance: pl.LazyFrame) -> tuple[int, ...]:
    # The years counted, oldest first
    held = by_circumstance.select(pl.col("year").unique().sort()).collect()
    return tuple(held["year"])


def hours() -> tuple[str, ...]:
    # As hourly names them, midnight first
    return tuple(f"{hour:02d}" for hour in range(24))


def limits() -> tuple[str, ...]:
    return tuple(f"{limit} mph" for limit in LIMITS)


def by_speed_limit(
    *, by_circumstance: pl.LazyFrame, grouping: Grouping
) -> pl.DataFrame:
    # Each speed limit's fatal share, apart for each value of the grouping,
    # so a fast road is compared with a fast road
    column = pl.col(grouping.column)
    rows = by_circumstance.filter(
        column.is_in(list(grouping.series)), pl.col("speed_limit").is_in(LIMITS)
    )
    shares = _fatal_shares(
        rows=rows,
        by=(
            pl.col("speed_limit"),
            column.replace_strict(grouping.series).alias("series"),
        ),
    )
    return shares.sort(pl.col("speed_limit").cast(pl.Int64), "series").select(
        category=pl.format("{} mph", "speed_limit"),
        series="series",
        collisions="collisions",
        fatal="fatal",
        share="share",
    )


def ratios(*, by_circumstance: pl.LazyFrame, comparison: Comparison) -> Ratios:
    # The fatal shares of either side as recorded, and their ratio pooled
    # over groups of like roads, Mantel and Haenszel's, so a difference the
    # roads explain is not put down to the circumstance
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
        recorded=_pooled(sides=whole),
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

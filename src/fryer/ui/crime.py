from dataclasses import dataclass
from typing import TYPE_CHECKING

import polars as pl

from fryer.ui.charts import OTHER
from fryer.ui.regions import ENGLAND_AND_WALES, in_region

if TYPE_CHECKING:
    from collections.abc import Mapping

# What the crime dashboard works out from the street crime aggregates, each
# figure from the rows readers see, never typed in
BY_REGION = "derived.street_crime_by_region"
BY_LSOA = "derived.street_crime_by_lsoa"
BY_OUTCOME = "derived.street_crime_by_outcome"
AGGREGATES = (BY_REGION, BY_LSOA, BY_OUTCOME)
# The base table, whose declaration names each force and type as police.uk
# writes them; the page reads its declaration, never its rows
STREET_CRIME = "police.street_crime"
# police.uk lists anti-social behaviour beside crimes, but it is not one, so
# every crime together leaves it out
ASB = "anti_social_behaviour"
ALL_CRIMES = "all_crimes"
ALL_CRIMES_NAME = "All crimes"
# The commonest types drawn each month, the rest folded into Other, as a
# chart has five colours
SHOWN_TYPES = 4
# The trend, a centred average of the twelve months about each: the mean of
# the year from six months before it and of the year from five before, so
# its weights are even about the month
HALF_YEAR = 6
YEAR_OF_MONTHS = 12
MONTH_NAMES = (
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
)
RECORDED, TREND = "Recorded", "Trend"
# A crime's outcome as first published, in five groups, by the names of
# police.uk's outcome categories, which derived.street_crime_by_outcome
# allows alone, older wordings among them: a suspect charged and every
# court's result in one, and the police's own disposals, as a caution, a
# local resolution or a penalty notice, in Other, with any category a waived
# key holds that is none of these. So is "No further action at this time",
# the files' wording until March 2014, which April's split into no suspect
# identified, mostly, unable to prosecute and formal action not in the
# public interest, so it is no one group of these
NO_FURTHER_ACTION = "No further action at this time"
UNDER_INVESTIGATION = "Under investigation"
NO_SUSPECT = "No suspect identified"
UNABLE = "Unable to prosecute"
CHARGED = "Charged or at court"
GROUPS = (UNDER_INVESTIGATION, NO_SUSPECT, UNABLE, CHARGED, OTHER)
OUTCOME_GROUPS: Mapping[str, str] = {
    "Under investigation": UNDER_INVESTIGATION,
    "Investigation complete; no suspect identified": NO_SUSPECT,
    "Unable to prosecute suspect": UNABLE,
    "Suspect charged": CHARGED,
    "Suspect charged as part of another case": CHARGED,
    "Awaiting court outcome": CHARGED,
    "Court result unavailable": CHARGED,
    "Court case unable to proceed": CHARGED,
    "Defendant sent to Crown Court": CHARGED,
    "Defendant found not guilty": CHARGED,
    "Offender sent to prison": CHARGED,
    "Offender given suspended prison sentence": CHARGED,
    "Offender given community sentence": CHARGED,
    "Offender fined": CHARGED,
    "Offender ordered to pay compensation": CHARGED,
    "Offender given conditional discharge": CHARGED,
    "Offender given absolute discharge": CHARGED,
    "Offender deprived of property": CHARGED,
    "Offender otherwise dealt with": CHARGED,
    "Offender imprisoned": CHARGED,
    "Offender given community penalty": CHARGED,
    "Offender sentenced as part of another case": CHARGED,
    "Suspect sent to Crown Court": CHARGED,
    "Suspect found not guilty": CHARGED,
    "Offender required to pay compensation": CHARGED,
}
# How concentrated a type is: the fewest areas holding half its crimes, and
# what the hundredth of areas holding the most of it hold
HALF = 0.5
HUNDREDTH = 100


@dataclass(frozen=True, kw_only=True)
class Drawn:
    # A chart's numbers and its series, in the order their colours are given
    frame: pl.DataFrame
    series: tuple[str, ...]


@dataclass(frozen=True, kw_only=True)
class Commonest:
    crime_type: str
    share: float


@dataclass(frozen=True, kw_only=True)
class YearInNumbers:
    year: int
    # Of the type picked, of every crime, and of anti-social behaviour
    crimes: int
    every: int
    asb: int
    # The months of the year held, and the forces with crimes in them
    months: int
    forces: int
    # The commonest type of crime; None where only anti-social behaviour was
    # recorded
    commonest: Commonest | None
    # Against the same months of the year before, as many as both years
    # hold, of the forces that supplied every one of them in both; None
    # without such months or forces
    change: float | None
    months_compared: int
    forces_compared: int


@dataclass(frozen=True, kw_only=True)
class Forces:
    # Each force with anything recorded in the region in the year, and the
    # months the year holds there
    frame: pl.DataFrame
    months: int


@dataclass(frozen=True, kw_only=True)
class Concentration:
    # Per type: the share of the areas holding half its crimes, and the share
    # of its crimes the hundredth of areas holding most hold, of the areas
    # where any crime or anti-social behaviour was recorded in the year
    frame: pl.DataFrame
    lsoas: int


@dataclass(frozen=True, kw_only=True)
class Held:
    # Of one type: the share of the areas holding half its crimes, and the
    # share of them the hundredth of areas holding most hold
    half: float
    top: float


@dataclass(frozen=True, kw_only=True)
class Outcomes:
    # Each type's crimes by the group of their outcome, as shares of them,
    # and the crimes of every type of no further action, in Other
    frame: pl.DataFrame
    crimes: int
    shares: Mapping[str, float]
    unsplit: int


def of_type(*, frame: pl.LazyFrame, crime_type: str) -> pl.LazyFrame:
    return frame.filter(is_type(crime_type=crime_type))


def is_type(*, crime_type: str) -> pl.Expr:
    if crime_type == ALL_CRIMES:
        return pl.col("crime_type") != ASB
    return pl.col("crime_type") == crime_type


def type_choices(*, types: Mapping[str, str]) -> dict[str, str]:
    # Every crime first, then each type by its name, as police.uk writes it
    return {ALL_CRIMES_NAME: ALL_CRIMES} | {
        name: label for label, name in sorted(types.items(), key=lambda each: each[1])
    }


def name_of_type(*, crime_type: str, types: Mapping[str, str]) -> str:
    return ALL_CRIMES_NAME if crime_type == ALL_CRIMES else types[crime_type]


def every_month(*, frame: pl.LazyFrame) -> pl.DataFrame:
    # Each month the aggregate holds from its first to its last, so a month
    # with no crime of a kind counts none rather than going unsaid
    first, last = (
        frame.select(first=pl.col("month").min(), last=pl.col("month").max())
        .collect()
        .row(0)
    )
    return pl.date_range(first, last, "1mo", eager=True).alias("month").to_frame()


def monthly_by_type(
    *, by_region: pl.LazyFrame, region: str, types: Mapping[str, str]
) -> Drawn:
    # The commonest types of crime over every month, the rest as Other
    crimes = of_type(
        frame=in_region(frame=by_region, region=region, whole=ENGLAND_AND_WALES),
        crime_type=ALL_CRIMES,
    )
    ranked = (
        crimes.group_by("crime_type")
        .agg(pl.col("crimes").sum())
        .sort("crimes", "crime_type", descending=[True, False])
        .collect()["crime_type"]
    )
    shown = tuple(types[each] for each in ranked[:SHOWN_TYPES])
    series = (*shown, OTHER) if len(ranked) > SHOWN_TYPES else shown
    name = pl.col("crime_type").replace_strict(types)
    counted = (
        crimes.group_by(
            "month",
            series=pl.when(name.is_in(shown)).then(name).otherwise(pl.lit(OTHER)),
        )
        .agg(pl.col("crimes").sum())
        .collect()
    )
    order = {each: place for place, each in enumerate(series)}
    frame = (
        every_month(frame=by_region)
        .join(
            pl.DataFrame({"series": series}, schema={"series": pl.String}), how="cross"
        )
        .join(counted, on=["month", "series"], how="left")
        .with_columns(pl.col("crimes").fill_null(0))
        .sort("month", pl.col("series").replace_strict(order))
    )
    return Drawn(frame=frame, series=series)


def per_day(*, by_region: pl.LazyFrame, region: str, crime_type: str) -> pl.DataFrame:
    # Each month's crimes per day, as a short month is not a quiet one, and
    # the trend through them, where it has a year about it
    counted = (
        of_type(
            frame=in_region(frame=by_region, region=region, whole=ENGLAND_AND_WALES),
            crime_type=crime_type,
        )
        .group_by("month")
        .agg(pl.col("crimes").sum())
        .collect()
    )
    year = pl.col("per_day").rolling_mean(window_size=YEAR_OF_MONTHS)
    return (
        every_month(frame=by_region)
        .join(counted, on="month", how="left")
        .with_columns(pl.col("crimes").fill_null(0))
        .with_columns(per_day=pl.col("crimes") / pl.col("month").dt.days_in_month())
        .with_columns(trend=(year.shift(1 - HALF_YEAR) + year.shift(-HALF_YEAR)) / 2)
    )


def trend_lines(*, days: pl.DataFrame) -> pl.DataFrame:
    # The crimes per day recorded and their trend, as two series
    return pl.concat(
        [
            days.select("month", series=pl.lit(RECORDED), per_day="per_day"),
            days.drop_nulls("trend").select(
                "month", series=pl.lit(TREND), per_day="trend"
            ),
        ]
    ).sort("month", "series")


def seasonal_factors(*, days: pl.DataFrame) -> pl.DataFrame | None:
    """Give each calendar month's crimes per day against the trend, as shares.

    Each month's ratio to the trend, the median of a calendar month's over
    the years it has a trend in, with how many, scaled so the twelve average
    the trend. Two years of months give each calendar month a trend in one
    year alone, so a month a force did not supply, which reads low, moves its
    factor as far; only from three ratios a month does the median pass it
    over. None until each month has a trend.
    """
    factors = (
        days.filter(pl.col("trend") > 0)
        .group_by(number=pl.col("month").dt.month())
        .agg(factor=(pl.col("per_day") / pl.col("trend")).median(), years=pl.len())
        .sort("number")
    )
    if factors.height < YEAR_OF_MONTHS:
        return None
    return factors.select(
        category=pl.col("number").replace_strict(
            dict(enumerate(MONTH_NAMES, start=1)), return_dtype=pl.String
        ),
        above=pl.col("factor") / pl.col("factor").mean() - 1,
        years="years",
    )


def regional_counts(
    *, by_region: pl.LazyFrame, year: int, crime_type: str, regions: Mapping[str, str]
) -> pl.DataFrame:
    # Every region's crimes of the year, by its code, as a map shades them,
    # and named
    return (
        of_type(frame=by_region, crime_type=crime_type)
        .filter(pl.col("month").dt.year() == year)
        .group_by(code="region_code")
        .agg(pl.col("crimes").sum())
        .sort("code")
        .collect()
        .select("code", region=pl.col("code").replace(regions), crimes="crimes")
    )


def force_counts(
    *,
    by_region: pl.LazyFrame,
    region: str,
    year: int,
    crime_type: str,
    forces: Mapping[str, str],
) -> Forces:
    # The most first, with the months each supplied anything in
    of_year = in_region(frame=by_region, region=region, whole=ENGLAND_AND_WALES).filter(
        pl.col("month").dt.year() == year
    )
    counted = (
        of_type(frame=of_year, crime_type=crime_type)
        .group_by("reported_by")
        .agg(pl.col("crimes").sum())
    )
    frame = (
        of_year.group_by("reported_by")
        .agg(months=pl.col("month").n_unique().cast(pl.Int64))
        .join(counted, on="reported_by", how="left")
        .with_columns(pl.col("crimes").fill_null(0))
        .collect()
        .select(
            category=pl.col("reported_by").replace_strict(forces),
            crimes="crimes",
            months="months",
        )
        .sort("crimes", "category", descending=[True, False])
    )
    months = of_year.select(pl.col("month").n_unique()).collect().item()
    return Forces(frame=frame, months=months)


def year_in_numbers(
    *, by_region: pl.LazyFrame, region: str, crime_type: str, year: int
) -> YearInNumbers | None:
    # None for a year with nothing of the type in the region
    rows = in_region(frame=by_region, region=region, whole=ENGLAND_AND_WALES)
    of_year = rows.filter(pl.col("month").dt.year() == year)
    crimes, every, asb, months, forces = (
        of_year.select(
            pl.col("crimes").filter(is_type(crime_type=crime_type)).sum(),
            pl.col("crimes")
            .filter(is_type(crime_type=ALL_CRIMES))
            .sum()
            .alias("every"),
            pl.col("crimes").filter(pl.col("crime_type") == ASB).sum().alias(ASB),
            pl.col("month").n_unique(),
            pl.col("reported_by").n_unique(),
        )
        .collect()
        .row(0)
    )
    if not crimes:
        return None
    compared = _compared(
        rows=rows, crime_type=crime_type, year=year, published=by_region
    )
    return YearInNumbers(
        year=year,
        crimes=crimes,
        every=every,
        asb=asb,
        months=months,
        forces=forces,
        commonest=_commonest(of_year=of_year, every=every) if every else None,
        change=compared.change,
        months_compared=compared.months,
        forces_compared=compared.forces,
    )


def _commonest(*, of_year: pl.LazyFrame, every: int) -> Commonest:
    crime_type, crimes = (
        of_type(frame=of_year, crime_type=ALL_CRIMES)
        .group_by("crime_type")
        .agg(pl.col("crimes").sum())
        .sort("crimes", "crime_type", descending=[True, False])
        .collect()
        .row(0)
    )
    return Commonest(crime_type=crime_type, share=crimes / every)


@dataclass(frozen=True, kw_only=True)
class _Compared:
    change: float | None
    months: int
    forces: int


def _compared(
    *, rows: pl.LazyFrame, crime_type: str, year: int, published: pl.LazyFrame
) -> _Compared:
    # Like for like: the months both years hold, of the forces that supplied
    # every one of them in both, so a force's missing month reads as no fall
    years = (year - 1, year)
    held = published.select(
        year=pl.col("month").dt.year(), number=pl.col("month").dt.month()
    ).unique()
    common = (
        held.filter(pl.col("year") == year)
        .join(held.filter(pl.col("year") == year - 1), on="number")
        .collect()["number"]
    )
    both = rows.filter(
        pl.col("month").dt.year().is_in(years),
        pl.col("month").dt.month().is_in(common.implode()),
    )
    supplied = (
        both.group_by("reported_by")
        .agg(pl.col("month").n_unique())
        .filter(pl.col("month") == len(years) * common.len())
        .collect()["reported_by"]
    )
    counted = (
        of_type(frame=both, crime_type=crime_type)
        .filter(pl.col("reported_by").is_in(supplied.implode()))
        .group_by(year=pl.col("month").dt.year())
        .agg(pl.col("crimes").sum())
        .collect()
    )
    totals = dict(zip(counted["year"], counted["crimes"], strict=True))
    before = totals.get(year - 1, 0)
    return _Compared(
        change=totals.get(year, 0) / before - 1 if before else None,
        months=common.len(),
        forces=supplied.len(),
    )


def concentration(
    *, by_lsoa: pl.LazyFrame, region: str, year: int, types: Mapping[str, str]
) -> Concentration:
    """Say how few areas hold most of each type's crimes, the fewest first.

    Of the areas where anything was recorded in the year, so each type is set
    against the same areas, and every crime together beside the types.
    """
    of_year = in_region(frame=by_lsoa, region=region, whole=ENGLAND_AND_WALES).filter(
        pl.col("year") == year
    )
    lsoas = of_year.select(pl.col("lsoa_code").n_unique()).collect().item()
    every = (
        of_type(frame=of_year, crime_type=ALL_CRIMES)
        .group_by("lsoa_code")
        .agg(pl.col("crimes").sum())
        .select(crime_type=pl.lit(ALL_CRIMES), crimes="crimes")
    )
    held = pl.col("crimes").cum_sum() / pl.col("crimes").sum()
    ranked = (
        pl.concat([of_year.select("crime_type", "crimes"), every])
        .sort("crime_type", "crimes", descending=[False, True])
        .with_columns(
            place=pl.int_range(1, pl.len() + 1).over("crime_type"),
            held=held.over("crime_type"),
        )
    )
    top = max(1, lsoas // HUNDREDTH)
    frame = (
        ranked.group_by("crime_type")
        .agg(
            half=pl.col("place").filter(pl.col("held") >= HALF).min() / lsoas,
            top=pl.col("crimes").filter(pl.col("place") <= top).sum()
            / pl.col("crimes").sum(),
            crimes=pl.col("crimes").sum(),
        )
        .collect()
        .with_columns(
            category=pl.col("crime_type").replace_strict(
                {ALL_CRIMES: ALL_CRIMES_NAME, **types}
            )
        )
        .sort("half", "category")
    )
    return Concentration(frame=frame, lsoas=lsoas)


def held_by(*, concentration: Concentration, crime_type: str) -> Held | None:
    # None for a type with no crime there that year
    rows = concentration.frame.filter(pl.col("crime_type") == crime_type)
    if rows.is_empty():
        return None
    half, top = rows.select("half", "top").row(0)
    return Held(half=half, top=top)


def outcomes(
    *,
    by_outcome: pl.LazyFrame,
    region: str,
    year: int,
    crime_type: str,
    types: Mapping[str, str],
) -> Outcomes:
    # Each type's outcomes as first published, the most crimes first, and the
    # shares of the type picked
    of_year = in_region(
        frame=by_outcome, region=region, whole=ENGLAND_AND_WALES
    ).filter(pl.col("year") == year)
    grouped = (
        of_year.group_by(
            "crime_type",
            series=pl.col("last_outcome_category").replace_strict(
                OUTCOME_GROUPS, default=OTHER
            ),
        )
        .agg(pl.col("crimes").sum())
        .collect()
    )
    by_type = pl.col("crimes").sum().over("crime_type")
    frame = (
        grouped.with_columns(share=pl.col("crimes") / by_type, total=by_type)
        .with_columns(
            category=pl.col("crime_type").replace_strict(types),
            order=pl.col("series").replace_strict(
                {group: place for place, group in enumerate(GROUPS)}
            ),
        )
        .sort("total", "category", "order", descending=[True, False, False])
        .select("category", "series", "share", "crimes")
    )
    picked = (
        of_type(frame=grouped.lazy(), crime_type=crime_type)
        .group_by("series")
        .agg(pl.col("crimes").sum())
        .collect()
    )
    crimes = picked.select(pl.col("crimes").sum()).item()
    unsplit = (
        of_year.filter(pl.col("last_outcome_category") == NO_FURTHER_ACTION)
        .select(pl.col("crimes").sum())
        .collect()
        .item()
    )
    return Outcomes(
        frame=frame,
        crimes=crimes,
        shares={series: counted / crimes for series, counted in picked.iter_rows()},
        unsplit=unsplit,
    )

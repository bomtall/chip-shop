import math
from dataclasses import dataclass
from typing import TYPE_CHECKING

import polars as pl

if TYPE_CHECKING:
    from collections.abc import Mapping

# What the world dashboard works out from the three world panels, each figure
# from the rows readers see, never typed in: the World Bank's development
# indicators, WHO's figures of health and Our World in Data's emissions
DEVELOPMENT = "derived.world_development"
HEALTH = "derived.world_health"
EMISSIONS = "derived.world_emissions"
# The world, by the World Bank's code of three letters, as the picker keeps
# it; WHO and Our World in Data each name it their own way
WORLD = "WLD"
WORLD_NAME = "World"
WHO_WORLD = "GLOBAL"
BOTH_SEXES = "SEX_BTSX"
SEXES: Mapping[str, str] = {
    "SEX_FMLE": "Women",
    "SEX_MLE": "Men",
    BOTH_SEXES: "Both sexes",
}
# The sustainable development goals' target 3.2: under-five mortality at
# least as low as 25 per 1,000 live births, in every country, by 2030
UNDER_FIVE_TARGET = 25
TARGET_YEAR = 2030
TARGET = f"Target for {TARGET_YEAR}"
# The year the goals' progress is measured from
GOALS_BEGAN = 2015
# The first year the charts of child mortality draw
CHILD_MORTALITY_SINCE = 1990
# Countries of fewer people are left out of what is said of the curve, as a
# small one's figures move far with a few deaths
LARGE = 1_000_000
COUNTRIES = "Countries"
# How many countries the ranked chart of child mortality shows
RANKED = 15
# The fewest countries a curve is fitted to, as two lie on a line whatever
FITTED = 3
# The years over which GDP and emissions are compared, to the last year with
# GDP: long enough that a recession or a cold winter does not decide it
DECOUPLING_YEARS = 15
DECOUPLED = "GDP up, emissions down"
BOTH_UP = "Both up"
OTHER = "Other"
# The shares of GDP per head the spread of incomes is told by
TOP, BOTTOM = 0.9, 0.1
# The newest year is short of figures while fewer than this share of the
# countries the year before has have them, as a source adds each country's
# as it reports; a country or two that has stopped reporting does not make
# it short. One rule, for every section that draws the newest year
COVERED = 0.95


@dataclass(frozen=True, kw_only=True)
class Fit:
    # Preston's curve, life expectancy as a line in the logarithm of income,
    # fitted to the countries of a year, each counted once
    countries: int
    per_doubling: float
    r_squared: float
    # The large countries furthest below the curve, furthest first
    below: tuple[str, ...]


@dataclass(frozen=True, kw_only=True)
class Short:
    # The newest year while far fewer countries have its figures than had
    # the year before's
    year: int
    countries: int
    before: int


@dataclass(frozen=True, kw_only=True)
class IncomeSpread:
    # The spread of each year, the newest left out while it is short
    frame: pl.DataFrame
    short: Short | None


@dataclass(frozen=True, kw_only=True)
class SpreadEnds:
    # One series of the spread, in its first year and its last
    series: str
    first_year: int
    first: float
    last_year: int
    last: float


@dataclass(frozen=True, kw_only=True)
class Counted:
    # The newest year of under-five mortality counted, the one after it left
    # out while it is short
    year: int
    short: Short | None


@dataclass(frozen=True, kw_only=True)
class Progress:
    # Under-five mortality against the 2030 target
    year: int
    countries: int
    met: int
    world: float
    # The world's yearly fall since the goals began, and the fall a year it
    # needs from now to reach the target by 2030, each a share; none needed
    # is told from 2030 on
    fallen: float
    needed: float | None


@dataclass(frozen=True, kw_only=True)
class Decoupled:
    first: int
    last: int
    countries: int
    produced: int
    # Of the countries with their consumption's emissions too
    consumed_of: int
    consumed: int


@dataclass(frozen=True, kw_only=True)
class InNumbers:
    name: str
    year: int
    life_expectancy: float | None
    gdp_per_head: float | None
    fertility_rate: float | None
    electricity_access: float | None
    # The newest survey's share in extreme poverty to the year, and its year
    extreme_poverty: float | None
    poverty_year: int | None


def places(*, development: pl.LazyFrame) -> dict[str, str]:
    # The world first, then every economy with a life expectancy, by name,
    # each kept by its code of three letters, which WHO and Our World in
    # Data name countries by too
    economies = (
        development.filter(~pl.col("grouping"), pl.col("life_expectancy").is_not_null())
        .select("economy_name", "economy_iso3_code")
        .unique()
        .sort("economy_name")
        .collect()
    )
    return {WORLD_NAME: WORLD} | dict(economies.iter_rows())


def name_of(*, places: Mapping[str, str], code: str) -> str:
    # A code the economies lack, as WHO's few places the World Bank does not
    # list, is shown as it is
    return {value: name for name, value in places.items()}.get(code, code)


def years(*, development: pl.LazyFrame) -> tuple[int, ...]:
    # Each year both life expectancy and GDP per head are given for some
    # economy, newest first, as the curve needs both
    return tuple(
        development.filter(
            pl.col("life_expectancy").is_not_null(),
            pl.col("gdp_per_head").is_not_null(),
        )
        .select(pl.col("year").unique().sort(descending=True))
        .collect()["year"]
    )


def short_of(*, rows: pl.LazyFrame) -> Short | None:
    # Of rows a country's year each: the newest year, while it has fewer than
    # COVERED of the countries the year before has
    counts = dict(rows.group_by("year").agg(pl.len()).collect().iter_rows())
    if not counts:
        return None
    year = max(counts)
    countries, before = counts[year], counts.get(year - 1, 0)
    if countries >= COVERED * before:
        return None
    return Short(year=year, countries=countries, before=before)


def curve_rows(*, development: pl.LazyFrame) -> pl.LazyFrame:
    # Each country's year with all three figures the curve is drawn from
    return development.filter(
        ~pl.col("grouping"),
        pl.all_horizontal(
            pl.col("life_expectancy", "gdp_per_head", "population").is_not_null()
        ),
    )


def preston(*, development: pl.LazyFrame, year: int, place: str) -> pl.DataFrame:
    # Every economy of the year with all three figures, the one picked
    # apart, drawn over the rest
    picked = pl.col("economy_iso3_code") == place
    return (
        curve_rows(development=development)
        .filter(pl.col("year") == year)
        .select(
            name="economy_name",
            group=pl.when(picked).then("economy_name").otherwise(pl.lit(COUNTRIES)),
            gdp_per_head="gdp_per_head",
            life_expectancy="life_expectancy",
            population="population",
        )
        .sort("name")
        .collect()
    )


def fit(*, curve: pl.DataFrame) -> Fit | None:
    # By least squares, with no solver: the slope is the covariance over the
    # variance. None of fewer than three countries, which fit no curve
    if curve.height < FITTED:
        return None
    logged = pl.col("gdp_per_head").log()
    life = pl.col("life_expectancy")
    slope, r = curve.select(
        (pl.cov(logged, life) / logged.var()).alias("slope"),
        pl.corr(logged, life).alias("r"),
    ).row(0)
    centre = curve.select(life.mean() - slope * logged.mean()).item()
    below = (
        curve.filter(pl.col("population") >= LARGE)
        .with_columns(off=life - (centre + slope * logged))
        .sort("off")
        .head(3)
    )
    return Fit(
        countries=curve.height,
        per_doubling=slope * math.log(2),
        r_squared=r**2,
        below=tuple(below["name"]),
    )


def spread(*, development: pl.LazyFrame) -> IncomeSpread:
    # How many times the GDP per head at the top tenth is the bottom tenth's,
    # each year: of countries, each counted once, and of people, each
    # country counted by its population; the newest year is left out while
    # it is short
    countries = development.filter(
        ~pl.col("grouping"),
        pl.col("gdp_per_head").is_not_null(),
        pl.col("population").is_not_null(),
    )
    short = short_of(rows=countries)
    if short is not None:
        countries = countries.filter(pl.col("year") != short.year)
    once = countries.group_by("year").agg(
        ratio=pl.col("gdp_per_head").quantile(TOP, interpolation="linear")
        / pl.col("gdp_per_head").quantile(BOTTOM, interpolation="linear"),
        series=pl.lit("Countries"),
    )
    reached = pl.col("population").cum_sum() / pl.col("population").sum()
    weighted = (
        countries.sort("gdp_per_head")
        .with_columns(reached=reached.over("year", order_by="gdp_per_head"))
        .group_by("year")
        .agg(
            ratio=pl.col("gdp_per_head").filter(pl.col("reached") >= TOP).first()
            / pl.col("gdp_per_head").filter(pl.col("reached") >= BOTTOM).first(),
            series=pl.lit("People"),
        )
    )
    frame = (
        pl.concat([once, weighted])
        .select("year", "series", "ratio")
        .sort("year", "series")
        .collect()
    )
    return IncomeSpread(frame=frame, short=short)


def spread_ends(*, frame: pl.DataFrame) -> tuple[SpreadEnds, ...]:
    # Of the spread's frame, each series by name
    ends = (
        frame.sort("year")
        .group_by("series")
        .agg(
            first_year=pl.col("year").first(),
            first=pl.col("ratio").first(),
            last_year=pl.col("year").last(),
            last=pl.col("ratio").last(),
        )
        .sort("series")
    )
    return tuple(SpreadEnds(**row) for row in ends.iter_rows(named=True))


def who_code(*, place: str) -> str:
    return WHO_WORLD if place == WORLD else place


def _of_both(*, health: pl.LazyFrame, code: str) -> pl.LazyFrame:
    return health.filter(
        pl.col("location_code") == code, pl.col("sex_code") == BOTH_SEXES
    )


def under_five_over_time(
    *, health: pl.LazyFrame, place: str, named: str
) -> pl.DataFrame:
    # The world's, the place picked's, and the target, as a line of its own
    shown = [WHO_WORLD] if place == WORLD else [WHO_WORLD, place]
    rates = pl.concat(
        [
            _of_both(health=health, code=who_code(place=code))
            .filter(
                pl.col("year") >= CHILD_MORTALITY_SINCE,
                pl.col("under_five_mortality").is_not_null(),
            )
            .select(
                "year",
                series=pl.lit(WORLD_NAME if code == WHO_WORLD else named),
                rate="under_five_mortality",
            )
            for code in shown
        ]
    ).collect()
    target = rates.select(
        pl.col("year").unique(), series=pl.lit(TARGET), rate=pl.lit(UNDER_FIVE_TARGET)
    )
    return pl.concat([rates, target.cast({"rate": pl.Float64})]).sort("year", "series")


def mortality_series(*, rates: pl.DataFrame, named: str) -> list[str]:
    # The world and the target first, so each keeps its hue whichever place
    # is picked, the world among them, then the place, where WHO rates it
    held = set(rates["series"]) - {WORLD_NAME, TARGET}
    return [WORLD_NAME, TARGET, *([named] if named in held else [])]


def _rated_countries(*, health: pl.LazyFrame) -> pl.LazyFrame:
    return health.filter(
        pl.col("location_type") == "COUNTRY",
        pl.col("sex_code") == BOTH_SEXES,
        pl.col("under_five_mortality").is_not_null(),
    )


def _countries_of(*, health: pl.LazyFrame, year: int) -> pl.LazyFrame:
    return _rated_countries(health=health).filter(pl.col("year") == year)


def counted_under_five(*, health: pl.LazyFrame) -> Counted | None:
    # The newest year a country's rate is given for, or the year before it
    # while that one is short; None of no rate
    rows = _rated_countries(health=health)
    newest = rows.select(pl.col("year").max()).collect().item()
    if newest is None:
        return None
    short = short_of(rows=rows)
    return Counted(year=newest if short is None else newest - 1, short=short)


def furthest_from_target(
    *, health: pl.LazyFrame, places: Mapping[str, str], year: int
) -> pl.DataFrame:
    highest = (
        _countries_of(health=health, year=year)
        .sort("under_five_mortality", "location_code", descending=[True, False])
        .head(RANKED)
        .collect()
    )
    return pl.DataFrame(
        {
            "name": [
                name_of(places=places, code=code) for code in highest["location_code"]
            ],
            "rate": highest["under_five_mortality"],
        },
        schema={"name": pl.String, "rate": pl.Float64},
    )


def progress(*, health: pl.LazyFrame, year: int) -> Progress | None:
    # None where the world's rate of the year or of the goals' start is not
    # given, as no fall can be told
    rates = _countries_of(health=health, year=year).select(
        pl.len(), (pl.col("under_five_mortality") <= UNDER_FIVE_TARGET).sum()
    )
    countries, met = rates.collect().row(0)
    world = dict(
        _of_both(health=health, code=WHO_WORLD)
        .select("year", "under_five_mortality")
        .collect()
        .iter_rows()
    )
    now, then = world.get(year), world.get(GOALS_BEGAN)
    if now is None or then is None or year <= GOALS_BEGAN:
        return None
    return Progress(
        year=year,
        countries=countries,
        met=met,
        world=now,
        fallen=1 - (now / then) ** (1 / (year - GOALS_BEGAN)),
        needed=None
        if year >= TARGET_YEAR
        else 1 - (UNDER_FIVE_TARGET / now) ** (1 / (TARGET_YEAR - year)),
    )


def ill_health(*, health: pl.LazyFrame, place: str) -> pl.DataFrame:
    # The years of life not lived in full health, life expectancy less
    # healthy life expectancy, as WHO's two figures give them, by sex
    return (
        health.filter(
            pl.col("location_code") == who_code(place=place),
            pl.col("life_expectancy").is_not_null(),
            pl.col("healthy_life_expectancy").is_not_null(),
        )
        .select(
            "year",
            series=pl.col("sex_code").replace_strict(SEXES),
            years=pl.col("life_expectancy") - pl.col("healthy_life_expectancy"),
            life_expectancy="life_expectancy",
            healthy_life_expectancy="healthy_life_expectancy",
        )
        .sort("year", "series")
        .collect()
    )


def decoupling(*, emissions: pl.LazyFrame) -> tuple[pl.DataFrame, Decoupled | None]:
    # GDP's change and CO2's, produced and consumed, over the years to the
    # last with GDP, for each large country with both at either end
    countries = emissions.filter(~pl.col("grouping"))
    last = (
        countries.filter(pl.col("gdp").is_not_null())
        .select(pl.col("year").max())
        .collect()
        .item()
    )
    if last is None:
        return pl.DataFrame(), None
    first = last - DECOUPLING_YEARS
    ends = [
        countries.filter(pl.col("year") == year).select(
            "country",
            *(
                pl.col(name).alias(f"{name}_{end}")
                for name in ("gdp", "co2", "consumption_co2", "population")
            ),
        )
        for year, end in ((first, "first"), (last, "last"))
    ]
    changed = (
        ends[0]
        .join(ends[1], on="country")
        .filter(
            pl.col("population_last") >= LARGE,
            pl.all_horizontal(
                pl.col("gdp_first", "gdp_last", "co2_first", "co2_last").is_not_null()
            ),
            pl.col("co2_first") > 0,
        )
        .select(
            name="country",
            gdp_change=pl.col("gdp_last") / pl.col("gdp_first") - 1,
            co2_change=pl.col("co2_last") / pl.col("co2_first") - 1,
            consumed_change=pl.col("consumption_co2_last")
            / pl.col("consumption_co2_first")
            - 1,
            population="population_last",
        )
        .with_columns(
            group=pl.when(pl.col("gdp_change") > 0, pl.col("co2_change") < 0)
            .then(pl.lit(DECOUPLED))
            .when(pl.col("gdp_change") > 0, pl.col("co2_change") > 0)
            .then(pl.lit(BOTH_UP))
            .otherwise(pl.lit(OTHER))
        )
        .sort("name")
        .collect()
    )
    grew = pl.col("gdp_change") > 0
    counted = changed.select(
        countries=pl.len(),
        produced=(grew & (pl.col("co2_change") < 0)).sum(),
        consumed_of=pl.col("consumed_change").is_not_null().sum(),
        consumed=(grew & (pl.col("consumed_change") < 0)).sum(),
    ).row(0, named=True)
    return changed, Decoupled(first=first, last=last, **counted)


def in_numbers(
    *, development: pl.LazyFrame, place: str, year: int, named: str
) -> InNumbers:
    rows = development.filter(pl.col("economy_iso3_code") == place).collect()
    of_year = rows.filter(pl.col("year") == year)

    def value(column: str) -> float | None:
        held = of_year[column].drop_nulls()
        return None if held.is_empty() else float(held[0])

    surveyed = rows.filter(
        pl.col("year") <= year, pl.col("extreme_poverty").is_not_null()
    ).sort("year")
    return InNumbers(
        name=named,
        year=year,
        life_expectancy=value("life_expectancy"),
        gdp_per_head=value("gdp_per_head"),
        fertility_rate=value("fertility_rate"),
        electricity_access=value("electricity_access"),
        extreme_poverty=None
        if surveyed.is_empty()
        else surveyed["extreme_poverty"][-1],
        poverty_year=None if surveyed.is_empty() else surveyed["year"][-1],
    )

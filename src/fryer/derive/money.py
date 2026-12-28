from functools import reduce

import polars as pl

# BIS writes each economy as its code and its name, as US: United States
NAMED = ": "
BY_MONTH = ("area_code", "month")
BY_QUARTER = ("area_code", "quarter")
BY_GEO = ("geo", "month")
# The European Union's 27 members, by the codes Eurostat gives them, Greece
# as EL, and the EU's and the euro area's figures, each of the members of its
# time or of a set number of them. Eurostat's other places are left out, as
# its data on countries outside the EU, EFTA and the candidate countries is
# for non-commercial use alone, so what is kept is under CC BY 4.0
MEMBERS = frozenset(
    {
        *("AT", "BE", "BG", "CY", "CZ", "DE", "DK", "EE", "EL", "ES", "FI"),
        *("FR", "HR", "HU", "IE", "IT", "LT", "LU", "LV", "MT", "NL", "PL"),
        *("PT", "RO", "SE", "SI", "SK"),
    }
)
EUROPEAN_GROUPINGS = frozenset({"EU27_2020", "EA", "EA19", "EA20", "EA21"})


def real_policy_rates(
    *, central_bank_policy_rates: pl.LazyFrame, long_consumer_prices: pl.LazyFrame
) -> pl.LazyFrame:
    # Each month's policy rate, as at its end, less consumer prices' rise on
    # a year before, so a rate below inflation is negative in real terms
    rates = _areas(
        frame=central_bank_policy_rates.filter(
            pl.col("freq") == "monthly", pl.col("obs_value").is_not_null()
        )
    ).select(
        "area_code",
        "area_name",
        month=_month(),
        policy_rate="obs_value",
    )
    inflation = _areas(
        frame=long_consumer_prices.filter(
            pl.col("freq") == "monthly",
            pl.col("unit_measure") == "year_on_year_changes_in_per_cent",
            pl.col("obs_value").is_not_null(),
        )
    ).select("area_code", month=_month(), inflation="obs_value")
    return (
        rates.join(inflation, on=BY_MONTH, how="left")
        .with_columns(real_rate=pl.col("policy_rate") - pl.col("inflation"))
        .select(*BY_MONTH, "area_name", "policy_rate", "inflation", "real_rate")
    )


def property_and_credit(
    *,
    selected_residential_property_prices: pl.LazyFrame,
    credit_to_gdp_gaps: pl.LazyFrame,
) -> pl.LazyFrame:
    # Homes' prices in real terms, as BIS deflates them by consumer prices,
    # beside credit to households and firms as a share of GDP and its gap
    # from its long-run trend, each quarter either has
    prices = _areas(
        frame=selected_residential_property_prices.filter(pl.col("value") == "real")
    )
    credit = _areas(frame=credit_to_gdp_gaps.rename({"borrowers_cty": "ref_area"}))
    measures = {
        "real_house_prices": prices.filter(pl.col("unit_measure") == "index_2010_100"),
        "real_house_price_change": prices.filter(
            pl.col("unit_measure") == "year_on_year_changes_in_per_cent"
        ),
        "credit_to_gdp": credit.filter(
            pl.col("cg_dtype") == "credit_to_gdp_ratios_actual_data"
        ),
        "credit_gap": credit.filter(
            pl.col("cg_dtype") == "credit_to_gdp_gaps_actual_minus_trend"
        ),
    }
    valued = reduce(
        lambda left, right: left.join(right, on=BY_QUARTER, how="full", coalesce=True),
        [
            frame.filter(pl.col("obs_value").is_not_null()).select(
                "area_code", quarter=_quarter(), **{name: "obs_value"}
            )
            for name, frame in measures.items()
        ],
    )
    # Named as each data set names them, so one that named an economy another
    # way would give it two rows, which its primary key refuses
    names = pl.concat(
        [frame.select("area_code", "area_name") for frame in (prices, credit)]
    )
    return valued.join(names.unique(), on="area_code", how="left").select(
        *BY_QUARTER, "area_name", *measures
    )


def europe(
    *, hicp_monthly: pl.LazyFrame, unemployment_monthly: pl.LazyFrame
) -> pl.LazyFrame:
    # All items' rise on a year before, and the share of the labour force
    # unemployed, seasonally adjusted, of all and of those under 25
    jobless = unemployment_monthly.filter(
        pl.col("unit") == "PC_ACT", pl.col("s_adj") == "SA", pl.col("sex") == "T"
    )
    measures = {
        "inflation": hicp_monthly.filter(
            pl.col("unit") == "RCH_A", pl.col("coicop18") == "TOTAL"
        ),
        "unemployment": jobless.filter(pl.col("age") == "TOTAL"),
        "youth_unemployment": jobless.filter(pl.col("age") == "Y_LT25"),
    }
    kept = pl.col("geo").is_in(MEMBERS | EUROPEAN_GROUPINGS)
    valued = reduce(
        lambda left, right: left.join(right, on=BY_GEO, how="full", coalesce=True),
        [
            frame.filter(kept, pl.col("obs_value").is_not_null()).select(
                "geo", month=_month(), **{name: "obs_value"}
            )
            for name, frame in measures.items()
        ],
    )
    return valued.select(
        "geo",
        grouping=pl.col("geo").is_in(EUROPEAN_GROUPINGS),
        month="month",
        **{name: name for name in measures},
    )


def _areas(*, frame: pl.LazyFrame) -> pl.LazyFrame:
    # Each economy's code and name apart, its code what joins one data set
    # to another, as each writes the name its own way
    named = pl.col("ref_area").str.splitn(NAMED, 2)
    return frame.with_columns(
        area_code=named.struct.field("field_0"), area_name=named.struct.field("field_1")
    )


def _month() -> pl.Expr:
    # A month as BIS and Eurostat write it, 2024-05, as its first day
    return (pl.col("time_period") + "-01").str.to_date("%Y-%m-%d")


def _quarter() -> pl.Expr:
    # A quarter as BIS writes it, 2024-Q2, as its first day
    year, quarter = (
        pl.col("time_period").str.split_exact("-Q", 1).struct.field(field)
        for field in ("field_0", "field_1")
    )
    return pl.date(year.cast(pl.Int32), (quarter.cast(pl.Int8) - 1) * 3 + 1, 1)

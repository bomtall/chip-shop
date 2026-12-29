import polars as pl

from fryer.derive.joined import side_by_side, with_names
from fryer.derive.periods import first_of_month, first_of_quarter

# BIS writes each economy as its code and its name, as US: United States
NAMED = ": "
# The BIS's euro area, by its code
BIS_EURO_AREA = "XM"
# The BIS's groups of economies in its property prices and credit, which are
# no economy: emerging and advanced economies, the euro area and the world.
# The euro area has one policy rate, so is an economy of the policy rates
BIS_GROUPINGS = frozenset({"4T", "5R", BIS_EURO_AREA, "XW"})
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
    # from its long-run trend, each quarter either has, each group of
    # economies marked apart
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
    valued = side_by_side(
        frames=[
            frame.filter(pl.col("obs_value").is_not_null()).select(
                "area_code",
                quarter=first_of_quarter(period=pl.col("time_period")),
                **{name: "obs_value"},
            )
            for name, frame in measures.items()
        ],
        on=BY_QUARTER,
    )
    return with_names(
        valued=valued,
        names=[frame.select("area_code", "area_name") for frame in (prices, credit)],
        on="area_code",
    ).select(
        *BY_QUARTER,
        "area_name",
        grouping=pl.col("area_code").is_in(BIS_GROUPINGS),
        **{name: name for name in measures},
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
    valued = side_by_side(
        frames=[
            frame.filter(kept, pl.col("obs_value").is_not_null()).select(
                "geo", month=_month(), **{name: "obs_value"}
            )
            for name, frame in measures.items()
        ],
        on=BY_GEO,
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
    # Both the BIS and Eurostat write a row's month in time_period
    return first_of_month(period=pl.col("time_period"))

import csv

import pytest

from fryer.core.declaration import DType
from fryer.core.fetch_pattern import FetchPattern
from fryer.core.zip_members import members_of
from tests.examples.golden import (
    ASSETS,
    declared_source,
    declared_table,
    every_key,
    fixtures,
)

# Each BIS data set is one key holding its whole series
KEY = "all"
# The columns of each that name an economy, a currency or an exchange; the
# OTC derivatives name a reporting economy, a counterparty's and two currencies
OTC_AREAS = ("der_rep_cty", "der_cpc", "der_curr_leg1", "der_curr_leg2")
AREAS = {
    "bis.central_bank_policy_rates": ("ref_area",),
    "bis.central_bank_total_assets": ("ref_area", "currency"),
    "bis.commercial_property_prices": ("ref_area",),
    "bis.consolidated_banking_statistics": ("l_rep_cty", "l_cp_country"),
    "bis.credit_to_gdp_gaps": ("borrowers_cty",),
    "bis.credit_to_the_non_financial_sector": ("borrowers_cty",),
    "bis.debt_securities_statistics": ("ref_area", "counterpart_area"),
    "bis.debt_service_ratios": ("borrowers_cty",),
    "bis.detailed_residential_property_prices": ("ref_area",),
    "bis.effective_exchange_rates": ("ref_area",),
    "bis.exchange_traded_derivatives": ("issue_cur", "xd_exchange"),
    "bis.global_liquidity_indicators": ("curr_denom", "borrowers_cty"),
    "bis.international_debt_securities": ("issuer_res", "issuer_nat", "issue_cur"),
    "bis.locational_banking_statistics": (
        "l_denom",
        "l_parent_cty",
        "l_rep_cty",
        "l_cp_country",
    ),
    "bis.long_consumer_prices": ("ref_area",),
    "bis.otc_derivatives_outstanding": OTC_AREAS,
    "bis.otc_derivatives_turnover": OTC_AREAS,
    "bis.selected_residential_property_prices": ("ref_area",),
    "bis.us_dollar_exchange_rates": ("ref_area", "currency"),
}
# The data sets that write a row for each group of series, and a column each
# group row gives that its observations leave empty
GROUPED = {
    "bis.commercial_property_prices": "unit_measure",
    "bis.consolidated_banking_statistics": "availability",
    "bis.credit_to_the_non_financial_sector": "decimals",
    "bis.detailed_residential_property_prices": "unit_measure",
    "bis.effective_exchange_rates": "unit_measure",
    "bis.exchange_traded_derivatives": "bis_unit",
    "bis.locational_banking_statistics": "availability",
}
# No economy or currency has a code starting ZZ, so no fixture row is a real
# series; each is named, and each note written, as no real one is
FAKE_CODE = "ZZ"
FAKE_NAME = "Fixture"
# The text columns kept as written that name nothing: when, and how shown
NAMING_NOTHING = frozenset({"time_period", "decimals"})
# How the source writes a period of each frequency, a 9 for any digit
PERIODS = {
    "annual": "9999",
    "half_yearly": "9999-S9",
    "quarterly": "9999-Q9",
    "monthly": "9999-99",
    "daily": "9999-99-99",
}
# The statuses of a value that does not exist, as on a day the markets close,
# that the source withholds, or that it did not collect
MISSING = frozenset(
    {
        "missing_value_data_cannot_exist",
        "missing_value_data_exist_but_were_not_collected",
        "missing_value_holiday_or_weekend",
        "missing_value_suppressed",
    }
)
# The data sets that also write NaN on some breaks in a series, most of them
# giving the value before the break
NO_VALUE_ON_SOME_BREAKS = frozenset({"bis.locational_banking_statistics"})
BREAK = "break"


def _shape(*, text: str) -> str:
    return "".join("9" if each.isdigit() else each for each in text)


def _observations(*, asset: str) -> list[dict[str, str]]:
    # The fixture's rows that give a period, by their headers
    (member,) = fixtures(asset=asset)[KEY].iterdir()
    period = declared_table(asset=asset).source_names()["time_period"]
    with member.open(encoding="utf-8", newline="") as file:
        return [row for row in csv.DictReader(file) if row[period]]


def test_every_bis_example_is_tested_here() -> None:
    assert sorted(AREAS) == [asset for asset in ASSETS if asset.startswith("bis.")]


def test_the_data_sets_with_group_rows_are_those_read_as_such() -> None:
    assert sorted(GROUPED) == [
        asset
        for asset in sorted(AREAS)
        if declared_source(asset=asset).fetch == FetchPattern.SDMX_GROUPED_ZIP
    ]


@pytest.mark.parametrize("asset", sorted(GROUPED))
def test_each_observation_takes_its_group_rows_attributes(asset: str) -> None:
    # The group rows are dropped, and what each gives is on every observation
    built = every_key(asset=asset)
    observations = _observations(asset=asset)
    given = GROUPED[asset]
    header = declared_table(asset=asset).source_names()[given]

    assert built.height == len(observations)
    assert not any(row[header] for row in observations)
    assert built[given].null_count() == 0


@pytest.mark.parametrize("asset", sorted(AREAS))
def test_the_fixture_has_no_real_rows(asset: str) -> None:
    built = every_key(asset=asset)
    written = [
        name
        for name, column in declared_table(asset=asset).columns.items()
        if column.dtype == DType.STR
        and column.map is None
        and name not in NAMING_NOTHING
    ]

    for name in AREAS[asset]:
        assert all(each.startswith(FAKE_CODE) for each in built[name]), name
    for name in written:
        assert all(FAKE_NAME in each for each in built[name].drop_nulls()), name


@pytest.mark.parametrize("asset", sorted(AREAS))
def test_the_fixture_is_the_one_member_its_source_names(asset: str) -> None:
    (member,) = fixtures(asset=asset)[KEY].iterdir()
    members = members_of(source=declared_source(asset=asset), key=KEY)
    header = member.read_text(encoding="utf-8").partition("\n")[0]

    names = list(declared_table(asset=asset).source_names().values())

    assert member.name.startswith(members.prefix)
    assert member.name.endswith(members.suffix)
    # In the source's order, as each declaration lists its columns, and
    # unquoted, as BIS writes it. A header read as CSV holds no label with a
    # comma; one read as written may, as it is the names joined by commas
    if declared_source(asset=asset).fetch == FetchPattern.UNQUOTED_HEADER_ZIP:
        assert header == ",".join(names)
    else:
        assert header.split(",") == names


@pytest.mark.parametrize("asset", sorted(AREAS))
def test_a_period_is_kept_as_written_for_its_frequency(asset: str) -> None:
    # One column holds every frequency, so no one time format reads it
    built = every_key(asset=asset)

    for frequency, period in zip(built["freq"], built["time_period"], strict=True):
        assert _shape(text=period) == PERIODS[frequency], period


@pytest.mark.parametrize("asset", sorted(AREAS))
def test_a_value_is_null_where_the_source_gives_none(asset: str) -> None:
    # The source writes NaN where no value can exist, on a holiday, or where
    # it withholds one, which is no value, not a broken one
    built = every_key(asset=asset)
    status = built["obs_status"]
    # Never null, so no status is taken for a reason a value is missing
    missing = status.is_in(MISSING).fill_null(value=False)
    nulls = built["obs_value"].is_null()
    unexplained = nulls & ~missing
    if asset in NO_VALUE_ON_SOME_BREAKS:
        unexplained &= status.ne_missing(BREAK)

    assert status.null_count() == 0
    assert not (missing & ~nulls).any()
    assert not unexplained.any()

import pytest

from fryer.core.declaration import DType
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
# The columns of each that name an economy or a currency
AREAS = {
    "bis.central_bank_policy_rates": ("ref_area",),
    "bis.credit_to_gdp_gaps": ("borrowers_cty",),
    "bis.debt_service_ratios": ("borrowers_cty",),
    "bis.long_consumer_prices": ("ref_area",),
    "bis.selected_residential_property_prices": ("ref_area",),
    "bis.us_dollar_exchange_rates": ("ref_area", "currency"),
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
    "quarterly": "9999-Q9",
    "monthly": "9999-99",
    "daily": "9999-99-99",
}
MISSING = "missing_value_data_cannot_exist"


def _shape(*, text: str) -> str:
    return "".join("9" if each.isdigit() else each for each in text)


def test_every_bis_example_is_tested_here() -> None:
    assert sorted(AREAS) == [asset for asset in ASSETS if asset.startswith("bis.")]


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

    assert member.name.startswith(members.prefix)
    assert member.name.endswith(members.suffix)
    # In the source's order, as each declaration lists its columns
    assert header.split(",") == list(
        declared_table(asset=asset).source_names().values()
    )


@pytest.mark.parametrize("asset", sorted(AREAS))
def test_a_period_is_kept_as_written_for_its_frequency(asset: str) -> None:
    # One column holds every frequency, so no one time format reads it
    built = every_key(asset=asset)

    for frequency, period in zip(built["freq"], built["time_period"], strict=True):
        assert _shape(text=period) == PERIODS[frequency], period


@pytest.mark.parametrize("asset", sorted(AREAS))
def test_a_value_is_null_where_no_value_can_exist(asset: str) -> None:
    # The source writes NaN there, which is no value, not a broken one
    built = every_key(asset=asset)

    missing = (built["obs_status"] == MISSING).to_list()
    assert built["obs_value"].is_null().to_list() == missing

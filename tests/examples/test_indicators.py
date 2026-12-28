import pytest

from tests.examples.golden import collected, fixtures
from tests.examples.test_who import KEYS as WHO
from tests.examples.test_world_bank import KEYS as WORLD_BANK


@pytest.mark.parametrize(("asset", "key"), [*WHO, *WORLD_BANK])
def test_a_key_holds_the_records_of_its_indicator_alone(asset: str, key: str) -> None:
    # As a fetch keeps them, since the key names the indicator
    built = collected(asset=asset, key=key, raw=fixtures(asset=asset)[key])

    assert set(built["indicator_code"]) == {key}

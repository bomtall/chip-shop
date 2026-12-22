from fryer.run.order import ordered
from fryer.run.output import KeyState, PlannedKey

RAW = "raw.example.sales"
SALES = "example.sales"


def _key(*, asset: str, key: str, state: KeyState) -> PlannedKey:
    return PlannedKey(
        asset=asset, key=key, state=state, reason="synthetic", estimated_bytes=None
    )


def test_assets_keep_their_order_and_each_goes_by_state_then_newest_first() -> None:
    keys = (
        _key(asset=RAW, key="2023-11", state=KeyState.CURRENT),
        _key(asset=RAW, key="2024-01", state=KeyState.MISSING),
        _key(asset=RAW, key="2023-12", state=KeyState.MISSING),
        _key(asset=SALES, key="2023-10", state=KeyState.UNAVAILABLE),
        _key(asset=SALES, key="2023-11", state=KeyState.FAILED),
        _key(asset=SALES, key="2023-12", state=KeyState.MISSING),
        _key(asset=SALES, key="2023-09", state=KeyState.STALE),
        _key(asset=SALES, key="2024-01", state=KeyState.STALE),
        _key(asset=SALES, key="2023-08", state=KeyState.CURRENT),
    )

    assert [(each.asset, each.key) for each in ordered(keys=keys)] == [
        (RAW, "2024-01"),
        (RAW, "2023-12"),
        (RAW, "2023-11"),
        (SALES, "2024-01"),
        (SALES, "2023-09"),
        (SALES, "2023-12"),
        (SALES, "2023-11"),
        (SALES, "2023-10"),
        (SALES, "2023-08"),
    ]

from fryer.run.output import KeyState, PlannedKey
from fryer.store.interface import KeyRef

SALES = "example.sales"


def test_a_ref_is_taken_from_anything_naming_one_key() -> None:
    planned = PlannedKey(
        asset=SALES,
        key="2024",
        state=KeyState.CURRENT,
        reason="up to date",
        estimated_bytes=None,
    )

    assert KeyRef.of(item=planned) == KeyRef(asset=SALES, key="2024")


def test_a_ref_is_named_as_a_person_reads_it() -> None:
    assert KeyRef(asset=SALES, key="2024").named == "example.sales 2024"

from fryer.core.ids import ContentHash, DataId
from fryer.core.keys import ExpectedKey
from fryer.run.comparison import Comparison
from fryer.run.promotion import Move, Ready, Rebuild, decided, ready
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import VersionRow, VersionStatus
from tests.run.test_attempts import FIRST, SECOND
from tests.run.test_estimates import SALES, synthetic_content, version_row
from tests.store.sample_export import synthetic_hash

KEYS = ("2013", "2024", "2025")
# What readers see: 2013 and 2024; 2025 is new
SEEN = {
    KeyRef(asset=SALES, key=key): synthetic_content(label=f"seen {key}")
    for key in KEYS[:2]
}
NOW = {
    KeyRef(asset=SALES, key=key): DataId(synthetic_hash(label=f"now {key}"))
    for key in KEYS
}
EXPECTED = {SALES: tuple(ExpectedKey(key=key, reads={}) for key in KEYS)}


def _pending(*, key: str, content: ContentHash) -> VersionRow:
    return version_row(key=key, content=content, size=100).model_copy(
        update={
            "run": SECOND,
            "data_id": NOW[KeyRef(asset=SALES, key=key)],
            "status": VersionStatus.PENDING,
        }
    )


def _compared(*, version: VersionRow) -> Comparison:
    return Comparison(
        asset=version.asset,
        key=version.key,
        run=version.run,
        data_id=version.data_id,
        published=SEEN[KeyRef(asset=SALES, key=version.key)],
        rebuilt=version.content_hash,
        same_inputs=True,
        rows_before=10,
        rows_after=12,
        columns=(),
    )


CHANGED_2013 = _pending(key="2013", content=synthetic_content(label="new 2013"))
SAME_2024 = _pending(key="2024", content=SEEN[KeyRef(asset=SALES, key="2024")])
NEW_2025 = _pending(key="2025", content=synthetic_content(label="new 2025"))
VERSIONS = (CHANGED_2013, SAME_2024, NEW_2025)


def _ready(*, versions: tuple[VersionRow, ...]) -> tuple[Ready, ...]:
    return ready(
        expected=EXPECTED,
        compared=[
            _compared(version=each)
            for each in versions
            if each.key in KEYS[:2] and each.status == VersionStatus.PENDING
        ],
        versions=versions,
        snapshot=SEEN,
        current=NOW,
        trusted=frozenset(),
    )


def test_an_asset_is_ready_once_every_key_readers_see_is_rebuilt() -> None:
    (found,) = _ready(versions=VERSIONS)

    assert [each.version for each in found.rebuilt] == [CHANGED_2013, SAME_2024]
    assert found.new == (NEW_2025,)


def test_an_asset_with_a_key_readers_see_not_rebuilt_yet_is_not_ready() -> None:
    assert _ready(versions=(CHANGED_2013, NEW_2025)) == ()


def test_a_key_already_built_as_readers_see_it_needs_no_rebuild() -> None:
    published = SAME_2024.model_copy(
        update={"run": FIRST, "status": VersionStatus.PUBLISHED}
    )

    (found,) = _ready(versions=(CHANGED_2013, published))

    assert [each.version for each in found.rebuilt] == [CHANGED_2013]
    # Not built yet, so it holds nothing back
    assert found.new == ()


def test_a_declared_change_publishes_every_changed_and_new_key() -> None:
    (found,) = _ready(versions=VERSIONS)

    promotion = decided(ready=found, undeclared=None)

    assert promotion.move == Move.PROMOTE
    assert promotion.pointers == {
        "2013": CHANGED_2013.content_hash,
        "2025": NEW_2025.content_hash,
    }
    assert promotion.aliased == (SAME_2024,)
    assert promotion.held_because is None


def test_an_undeclared_change_holds_all_of_the_asset_and_says_why() -> None:
    (found,) = _ready(versions=VERSIONS)

    promotion = decided(ready=found, undeclared="its golden is unchanged")

    assert promotion.move == Move.HOLD
    assert promotion.pointers == {}
    assert promotion.aliased == ()
    assert promotion.held_because == (
        "1 of 2 keys rebuilt differ from what readers see, and the change is not"
        " declared: its golden is unchanged; 2013: 2 more rows"
    )


def test_rebuilds_all_the_same_alias_whatever_was_declared() -> None:
    same = Ready(
        asset=SALES,
        rebuilt=(Rebuild(version=SAME_2024, comparison=_compared(version=SAME_2024)),),
        new=(NEW_2025,),
        trusted=(),
        withdrawn=(),
    )

    promotion = decided(ready=same, undeclared="its golden is unchanged")

    assert promotion.move == Move.ALIAS
    # Readers see nothing change, so the new key is left to the plan
    assert promotion.pointers == {}
    assert promotion.aliased == (SAME_2024,)


def _trusting(
    *, compared: tuple[VersionRow, ...], trusted: tuple[str, ...]
) -> tuple[Ready, ...]:
    return ready(
        expected=EXPECTED,
        compared=[_compared(version=each) for each in compared],
        versions=(*compared, NEW_2025),
        snapshot=SEEN,
        current=NOW,
        trusted=frozenset(KeyRef(asset=SALES, key=key) for key in trusted),
    )


def test_an_asset_whose_proof_level_rebuilds_nothing_aliases_with_no_rebuild() -> None:
    (found,) = _trusting(compared=(), trusted=KEYS[:2])

    promotion = decided(ready=found, undeclared=None)

    assert found.rebuilt == ()
    assert promotion.move == Move.ALIAS
    assert promotion.trusted == KEYS[:2]
    assert promotion.pointers == {}


def test_keys_rebuilt_as_readers_see_them_alias_those_left_unrebuilt() -> None:
    (found,) = _trusting(compared=(SAME_2024,), trusted=("2013",))

    promotion = decided(ready=found, undeclared="its golden is unchanged")

    assert promotion.move == Move.ALIAS
    assert promotion.aliased == (SAME_2024,)
    assert promotion.trusted == ("2013",)


def test_a_key_rebuilt_to_other_content_holds_keys_left_unrebuilt() -> None:
    (found,) = _trusting(compared=(CHANGED_2013,), trusted=("2024",))

    # Even were its change declared, the key left unrebuilt is of old logic
    promotion = decided(ready=found, undeclared=None)

    assert promotion.move == Move.HOLD
    assert promotion.trusted == ()
    assert promotion.held_because == (
        "1 of 1 keys rebuilt differ from what readers see, and its proof level"
        " left 1 of its keys unrebuilt; 2013: 2 more rows"
    )


# 2024 built as now comes out as a rollback withdrew, so it is never rebuilt
WITHDRAWN_2024 = _pending(
    key="2024", content=synthetic_content(label="withdrawn 2024")
).model_copy(update={"status": VersionStatus.REJECTED})


def test_a_key_a_rollback_withdrew_is_not_waited_for_but_holds_its_asset() -> None:
    (found,) = _ready(versions=(CHANGED_2013, WITHDRAWN_2024))

    # Even were its change declared, the withdrawn key is of the old logic
    promotion = decided(ready=found, undeclared=None)

    assert found.withdrawn == ("2024",)
    assert promotion.move == Move.HOLD
    assert promotion.pointers == {}
    assert promotion.held_because == (
        "1 of 1 keys rebuilt differ from what readers see, and a rollback withdrew"
        " what 1 of its keys build to now; waiting for a fix; 2013: 2 more rows"
    )


def test_rebuilds_the_same_beside_a_withdrawn_key_alias() -> None:
    same_2013 = _pending(key="2013", content=SEEN[KeyRef(asset=SALES, key="2013")])
    (found,) = _ready(versions=(same_2013, WITHDRAWN_2024))

    promotion = decided(ready=found, undeclared=None)

    # Readers see nothing change, so nothing of what was withdrawn comes back
    assert promotion.move == Move.ALIAS
    assert promotion.aliased == (same_2013,)

import tomllib

import pytest

from fryer.core.data_id import inputs_hash
from fryer.core.declaration import Declaration, ProofKind, ProofLevel, proof_level
from fryer.core.golden import Golden
from fryer.core.keys import ExpectedKey
from fryer.run.awaiting import current_data_ids
from fryer.run.planner import AssetHashes, data_id_parts
from fryer.run.proof import aliased_unrebuilt, proofs, proved, trusted
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import (
    InputRow,
    RunOutcome,
    RunRow,
    VersionRow,
    VersionStatus,
)
from tests.core.declarations import MINIMAL
from tests.run.goldens import FixedGoldens
from tests.run.test_attempts import FIRST, SECOND
from tests.run.test_estimates import SALES, synthetic_content, version_row
from tests.store.sample_export import sample_time, synthetic_hash

RAW = f"raw.{SALES}"
KEYS = ("2023", "2024", "2025")
EXPECTED = {
    RAW: tuple(ExpectedKey(key=key, reads={}) for key in KEYS),
    SALES: tuple(ExpectedKey(key=key, reads={RAW: (key,)}) for key in KEYS),
}
REFS = [KeyRef(asset=SALES, key=key) for key in KEYS]
SNAPSHOT = {
    KeyRef(asset=asset, key=key): synthetic_content(label=f"{asset} {key}")
    for asset in (RAW, SALES)
    for key in KEYS
}
# What readers see, built by the code of version_row from the raw readers see
VERSIONS = tuple(
    version_row(key=ref.key, content=SNAPSHOT[ref], size=10).model_copy(
        update={
            "inputs_hash": inputs_hash(
                inputs={RAW: {ref.key: SNAPSHOT[KeyRef(asset=RAW, key=ref.key)]}}
            )
        }
    )
    for ref in REFS
)
OLD = AssetHashes(
    code_hash=VERSIONS[0].code_hash,
    config_hash=VERSIONS[0].config_hash,
    environment_hash=VERSIONS[0].environment_hash,
)
NOW = OLD.model_copy(update={"code_hash": synthetic_hash(label="refactored")})
CURRENT = current_data_ids(expected=EXPECTED, hashes={SALES: NOW}, snapshot=SNAPSHOT)
COMMIT = synthetic_hash(label="commit")[:40]
BUILT_BY = RunRow(
    run=FIRST,
    started_at=sample_time(day=1, minute=0),
    ended_at=sample_time(day=1, minute=5),
    git_sha=COMMIT,
    git_dirty=False,
    image_digest=None,
    outcome=RunOutcome.SUCCEEDED,
)
GOLDEN = Golden(content={"2024": synthetic_hash(label="fixture")})
UNCHANGED = FixedGoldens(now_held={SALES: GOLDEN}, commits={COMMIT: {SALES: GOLDEN}})
ONE_KEY = ProofLevel(kind=ProofKind.KEYS, keys=1)
EXAMPLES = ProofLevel(kind=ProofKind.EXAMPLES, keys=None)


def _declared(*, verify: str) -> Declaration:
    return Declaration.model_validate({**tomllib.loads(MINIMAL), "verify": verify})


def _proofs(
    *, verify: str, hashes: AssetHashes, goldens: FixedGoldens
) -> dict[str, ProofLevel]:
    return proofs(
        declarations={SALES: _declared(verify=verify)},
        expected=EXPECTED,
        hashes={SALES: hashes},
        snapshot=SNAPSHOT,
        versions=VERSIONS,
        runs=(BUILT_BY,),
        goldens=goldens,
    )


@pytest.mark.parametrize("verify", ["keys:1", "examples"])
def test_a_weaker_proof_stands_where_the_goldens_say_nothing_changed(
    verify: str,
) -> None:
    found = _proofs(verify=verify, hashes=NOW, goldens=UNCHANGED)

    assert found == {SALES: proof_level(verify=verify)}


def test_a_full_proof_or_a_declared_change_or_no_change_is_rebuilt_in_full() -> None:
    declared = FixedGoldens(
        now_held={SALES: Golden(content={"2024": synthetic_hash(label="new")})},
        commits={COMMIT: {SALES: GOLDEN}},
    )

    assert _proofs(verify="full", hashes=NOW, goldens=UNCHANGED) == {}
    assert _proofs(verify="keys:1", hashes=NOW, goldens=declared) == {}
    # Readers see what the code builds now, so there is nothing to prove
    assert _proofs(verify="keys:1", hashes=OLD, goldens=UNCHANGED) == {}


def test_keys_n_rebuilds_the_same_n_keys_each_time_and_others_for_other_logic() -> None:
    many = [KeyRef(asset=SALES, key=str(year)) for year in range(1995, 2025)]
    count = 3
    three = ProofLevel(kind=ProofKind.KEYS, keys=count)

    drawn = proved(keys=many, hashes=NOW, level=three)

    assert len(drawn) == count
    assert drawn <= set(many)
    assert proved(keys=list(reversed(many)), hashes=NOW, level=three) == drawn
    assert proved(keys=many, hashes=OLD, level=three) != drawn


def test_full_rebuilds_every_key_and_examples_none() -> None:
    full = ProofLevel(kind=ProofKind.FULL, keys=None)
    more = ProofLevel(kind=ProofKind.KEYS, keys=len(REFS) + 1)

    assert proved(keys=REFS, hashes=NOW, level=full) == set(REFS)
    assert proved(keys=REFS, hashes=NOW, level=more) == set(REFS)
    assert proved(keys=REFS, hashes=NOW, level=EXAMPLES) == frozenset()


def _trusted(
    *, level: ProofLevel, versions: tuple[VersionRow, ...]
) -> dict[KeyRef, ProofLevel]:
    return trusted(
        expected=EXPECTED,
        hashes={SALES: NOW},
        snapshot=SNAPSHOT,
        versions=versions,
        current=CURRENT,
        proofs={SALES: level},
    )


def test_the_keys_a_proof_level_does_not_rebuild_are_trusted() -> None:
    (drawn,) = proved(keys=REFS, hashes=NOW, level=ONE_KEY)

    assert _trusted(level=ONE_KEY, versions=VERSIONS) == {
        ref: ONE_KEY for ref in REFS if ref != drawn
    }
    assert _trusted(level=EXAMPLES, versions=VERSIONS) == dict.fromkeys(REFS, EXAMPLES)


def test_a_key_already_as_built_now_or_with_no_data_id_is_not_trusted() -> None:
    first, *rest = REFS
    rebuilt = VERSIONS[0].model_copy(
        update={
            "run": SECOND,
            "data_id": CURRENT[first],
            **NOW.model_dump(),
            "status": VersionStatus.ALIASED,
        }
    )

    assert _trusted(level=EXAMPLES, versions=(*VERSIONS, rebuilt)) == dict.fromkeys(
        rest, EXAMPLES
    )
    unread = trusted(
        expected=EXPECTED,
        hashes={SALES: NOW},
        snapshot=SNAPSHOT,
        versions=VERSIONS,
        current={ref: each for ref, each in CURRENT.items() if ref != first},
        proofs={SALES: EXAMPLES},
    )
    assert unread == dict.fromkeys(rest, EXAMPLES)


def test_a_key_whose_inputs_moved_since_it_was_built_is_not_trusted() -> None:
    # Aliased, it would be said to be built from inputs it never read
    rest = REFS[1:]
    moved = VERSIONS[0].model_copy(
        update={"inputs_hash": synthetic_hash(label="raw since replaced")}
    )

    assert _trusted(level=EXAMPLES, versions=(moved, *VERSIONS[1:])) == (
        dict.fromkeys(rest, EXAMPLES)
    )


def test_a_trusted_key_is_aliased_under_its_data_id_now() -> None:
    ref = REFS[1]
    raw = KeyRef(asset=RAW, key=ref.key)

    version, read = aliased_unrebuilt(
        run=SECOND,
        ref=ref,
        expected=EXPECTED[SALES][1],
        hashes=NOW,
        snapshot=SNAPSHOT,
        size=10,
    )

    assert version == VersionRow(
        run=SECOND,
        asset=SALES,
        key=ref.key,
        content_hash=SNAPSHOT[ref],
        data_id=CURRENT[ref],
        code_hash=NOW.code_hash,
        config_hash=NOW.config_hash,
        environment_hash=NOW.environment_hash,
        inputs_hash=data_id_parts(
            reads={RAW: (ref.key,)}, hashes=NOW, snapshot=SNAPSHOT
        ).inputs_hash,
        bytes=10,
        status=VersionStatus.ALIASED,
    )
    assert read == InputRow(
        data_id=CURRENT[ref],
        input_asset=RAW,
        input_key=ref.key,
        input_content_hash=SNAPSHOT[raw],
    )

import shutil
from pathlib import PurePosixPath
from typing import TYPE_CHECKING

import pytest

from fryer.core.code_hash import CodeHashError
from fryer.core.declaration import ProofLevel, proof_level
from fryer.core.golden import Golden
from fryer.core.graph import load_graph
from fryer.run.against import HASHING, Commit, Declared, against, declared_at
from fryer.run.output import Expected, LogicPart, Rebuilds
from fryer.run.planner import AssetHashes
from tests.cli.fixture import CODE
from tests.examples.golden import DATASETS
from tests.run.goldens import FixedGoldens
from tests.store.sample_export import synthetic_hash

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.run.output import AgainstOutput, AssetChange

SALES = "example.sales"
TOTALS = "example.totals"
HASHES = AssetHashes(
    code_hash=synthetic_hash(label="code"),
    config_hash=synthetic_hash(label="config"),
    environment_hash=synthetic_hash(label="environment"),
)
NEW_CODE = HASHES.model_copy(update={"code_hash": synthetic_hash(label="new code")})
GOLDEN = Golden(content={"2024": synthetic_hash(label="2024")})
HASHED = synthetic_hash(label="hashing")
# Totals reads sales through raw totals, as a derived table's source may, and
# raw sales both directly and through sales
INPUTS = {
    f"raw.{SALES}": (),
    SALES: (f"raw.{SALES}",),
    f"raw.{TOTALS}": (SALES, f"raw.{SALES}"),
    TOTALS: (f"raw.{TOTALS}",),
}


FULL = proof_level(verify="full")


def _declared(
    *,
    hashes: AssetHashes | None = HASHES,
    golden: Golden | None = GOLDEN,
    proof: ProofLevel = FULL,
) -> Declared:
    return Declared(
        hashes=hashes,
        unhashed=None if hashes is not None else "fryer.build.sales is not there",
        golden=golden,
        proof=proof,
    )


def _commit(*, sha: str, tables: dict[str, Declared], hashing: str = HASHED) -> Commit:
    return Commit(sha=sha, dirty=False, tables=tables, inputs=INPUTS, hashing=hashing)


def _against(*, now: dict[str, Declared], then: dict[str, Declared]) -> AgainstOutput:
    return against(
        ref="main",
        now=_commit(sha="0" * 40, tables=now),
        then=_commit(sha="1" * 40, tables=then),
    )


def _only(*, output: AgainstOutput) -> AssetChange:
    (change,) = output.assets
    return change


def test_the_same_code_config_and_environment_rebuild_nothing() -> None:
    change = _only(output=_against(now={SALES: _declared()}, then={SALES: _declared()}))

    assert change.expected == Expected.UNCHANGED
    assert change.changed == ()
    assert change.rebuilds == Rebuilds.NOTHING
    assert change.reason == "same code, config and environment: nothing rebuilds"


def test_a_change_of_logic_with_its_golden_alone_aliases_or_holds() -> None:
    change = _only(
        output=_against(
            now={SALES: _declared(hashes=NEW_CODE)}, then={SALES: _declared()}
        )
    )

    assert change.expected == Expected.ALIAS_OR_HOLD
    assert change.changed == (LogicPart.CODE,)
    assert change.golden_keys == ()
    assert (change.proof, change.rebuilds) == ("full", Rebuilds.EVERY_KEY)
    assert "golden.toml is unchanged, so the asset aliases" in change.reason
    assert "holds whole if one differs" in change.reason


def _proved(*, verify: str, golden: Golden) -> AssetChange:
    # A change of code under the proof level given, with the golden now given
    proof = proof_level(verify=verify)
    return _only(
        output=_against(
            now={SALES: _declared(hashes=NEW_CODE, golden=golden, proof=proof)},
            then={SALES: _declared(proof=proof)},
        )
    )


def test_keys_rebuild_that_many_keys_of_a_change_its_golden_does_not_declare() -> None:
    change = _proved(verify="keys:3", golden=GOLDEN)

    assert change.expected == Expected.ALIAS_OR_HOLD
    assert (change.proof, change.rebuilds) == ("keys:3", Rebuilds.DRAWN_KEYS)
    assert "so keys:3 rebuilds 3 of its keys drawn by the new logic" in change.reason
    assert "any key whose inputs moved since it was built" in change.reason
    assert "the rest alias unrebuilt" in change.reason


def test_examples_rebuild_no_key_of_a_change_its_golden_does_not_declare() -> None:
    change = _proved(verify="examples", golden=GOLDEN)

    assert change.expected == Expected.ALIAS_OR_HOLD
    assert (change.proof, change.rebuilds) == ("examples", Rebuilds.NO_KEY)
    assert "which examples takes as proof: no key is rebuilt but" in change.reason


@pytest.mark.parametrize("verify", ["keys:3", "examples"])
def test_a_declared_change_rebuilds_every_key_whatever_the_proof_level(
    verify: str,
) -> None:
    # Promoting publishes every key as built now, so each is rebuilt for it
    change = _proved(verify=verify, golden=Golden(content={"2024": "d" * 64}))

    assert change.expected == Expected.PROMOTE
    assert (change.proof, change.rebuilds) == (verify, Rebuilds.EVERY_KEY)


def test_a_golden_changed_with_the_logic_declares_a_promotion() -> None:
    config = HASHES.model_copy(update={"config_hash": "c" * 64})
    added = Golden(content={**GOLDEN.content, "2025": "d" * 64})

    change = _only(
        output=_against(
            now={SALES: _declared(hashes=config, golden=added)},
            then={SALES: _declared()},
        )
    )

    assert change.expected == Expected.PROMOTE
    assert change.changed == (LogicPart.CONFIG,)
    # A key added declares a change as a hash changed does
    assert change.golden_keys == ("2025",)
    assert "golden.toml changed for 2025, which declares it" in change.reason


def test_a_golden_added_with_the_example_lists_its_keys() -> None:
    environment = HASHES.model_copy(update={"environment_hash": "e" * 64})

    change = _only(
        output=_against(
            now={SALES: _declared(hashes=environment)},
            then={SALES: _declared(golden=None)},
        )
    )

    assert change.expected == Expected.PROMOTE
    assert change.changed == (LogicPart.ENVIRONMENT,)
    assert change.golden_keys == ("2024",)


def test_a_golden_changed_alone_rebuilds_nothing_and_says_so() -> None:
    change = _only(
        output=_against(now={SALES: _declared(golden=None)}, then={SALES: _declared()})
    )

    assert change.expected == Expected.UNCHANGED
    assert change.golden_keys == ("2024",)
    assert change.reason.endswith(
        "nothing rebuilds, though examples/example.sales/golden.toml changed for 2024"
    )


def test_code_the_code_now_cannot_hash_at_the_other_commit_has_changed() -> None:
    change = _only(
        output=_against(now={SALES: _declared()}, then={SALES: _declared(hashes=None)})
    )

    assert change.expected == Expected.ALIAS_OR_HOLD
    assert change.changed == (LogicPart.CODE,)
    assert (
        "code changed, as its code at main cannot be hashed now:"
        " fryer.build.sales is not there"
    ) in change.reason


def test_an_asset_on_one_side_only_is_added_or_removed() -> None:
    output = _against(now={SALES: _declared()}, then={TOTALS: _declared()})

    added, removed = output.assets
    assert (added.asset, added.expected) == (SALES, Expected.ADDED)
    assert added.rebuilds == Rebuilds.EVERY_KEY
    assert "not declared at main: its keys are built new" in added.reason
    assert (removed.asset, removed.expected) == (TOTALS, Expected.REMOVED)
    assert removed.rebuilds == Rebuilds.NOTHING
    assert removed.reason == "declared at main, and not now: nothing builds it"


def test_what_reads_an_asset_whose_logic_changes_says_so() -> None:
    output = _against(
        now={SALES: _declared(hashes=NEW_CODE), TOTALS: _declared()},
        then={SALES: _declared(), TOTALS: _declared()},
    )

    sales, totals = output.assets
    assert sales.upstream == ()
    assert totals.expected == Expected.UNCHANGED
    assert totals.upstream == (SALES,)
    assert totals.reason.endswith(
        "reads example.sales, whose logic changes, so a key of it promoted to"
        " other content rebuilds what reads it, as new data"
    )


def test_an_asset_now_that_nothing_reads_has_no_upstream() -> None:
    output = against(
        ref="main",
        now=Commit(
            sha="0" * 40,
            dirty=True,
            tables={SALES: _declared()},
            inputs={},
            hashing=HASHED,
        ),
        then=_commit(sha="1" * 40, tables={SALES: _declared(hashes=NEW_CODE)}),
    )

    assert output.dirty
    assert _only(output=output).upstream == ()


def test_a_change_to_the_code_that_hashes_is_flagged() -> None:
    output = against(
        ref="main",
        now=_commit(sha="0" * 40, tables={}),
        then=_commit(sha="1" * 40, tables={}, hashing=synthetic_hash(label="old")),
    )

    assert output.hashing_changed
    assert (output.against, output.commit, output.head) == ("main", "1" * 40, "0" * 40)


def _graph_folder(*, tmp_path: Path) -> Path:
    datasets = tmp_path / "datasets"
    datasets.mkdir()
    name = "ons.regions_december_2023.toml"
    (datasets / name).write_text((DATASETS / name).read_text(encoding="utf-8"))
    return datasets


def test_each_table_asset_is_hashed_with_its_golden_and_proof(tmp_path: Path) -> None:
    graph = load_graph(directory=_graph_folder(tmp_path=tmp_path))
    golden = Golden(content={"BSC": "b" * 64})
    goldens = FixedGoldens(
        now_held={"ons.regions_december_2023": golden}, commits={"1" * 40: {}}
    )

    now = declared_at(graph=graph, code=CODE, goldens=goldens, commit=None)
    then = declared_at(graph=graph, code=CODE, goldens=goldens, commit="1" * 40)

    (declared,) = now.tables.values()
    assert declared.golden == golden
    assert declared.proof == FULL
    assert declared.hashes is not None
    assert then.tables["ons.regions_december_2023"].golden is None
    assert now.hashing == then.hashing
    assert set(now.inputs) == {
        "raw.ons.regions_december_2023",
        "ons.regions_december_2023",
    }


def test_code_that_cannot_be_hashed_is_refused_now_and_noted_then(
    tmp_path: Path,
) -> None:
    graph = load_graph(directory=_graph_folder(tmp_path=tmp_path))
    empty = tmp_path / "src"
    empty.mkdir()
    code = CODE.model_copy(update={"source": empty})
    goldens = FixedGoldens(now_held={}, commits={"1" * 40: {}})

    with pytest.raises(CodeHashError):
        declared_at(graph=graph, code=code, goldens=goldens, commit=None)
    then = declared_at(graph=graph, code=code, goldens=goldens, commit="1" * 40)

    (declared,) = then.tables.values()
    assert declared.hashes is None
    assert declared.unhashed is not None
    assert "is not a module in fryer" in declared.unhashed
    # A tree without the code that hashes differs from one with it
    full = declared_at(graph=graph, code=CODE, goldens=goldens, commit="1" * 40)
    assert then.hashing != full.hashing


@pytest.mark.parametrize("path", HASHING, ids=str)
def test_a_change_to_any_code_that_works_out_data_ids_is_flagged(
    tmp_path: Path, path: PurePosixPath
) -> None:
    graph = load_graph(directory=_graph_folder(tmp_path=tmp_path))
    source = tmp_path / "src"
    shutil.copytree(CODE.source / "fryer", source / "fryer")
    code = CODE.model_copy(update={"source": source})
    goldens = FixedGoldens(now_held={}, commits={"1" * 40: {}})
    before = declared_at(graph=graph, code=code, goldens=goldens, commit="1" * 40)

    changed = source / path
    changed.write_text(f"{changed.read_text(encoding='utf-8')}\n# changed\n")

    after = declared_at(graph=graph, code=code, goldens=goldens, commit="1" * 40)
    assert after.hashing != before.hashing


def test_the_code_that_picks_each_build_module_is_watched() -> None:
    # Which entries are hashed, and which build each pattern names, move every
    # table asset's code hash without moving any module it reaches
    assert PurePosixPath("fryer", "run", "code.py") in HASHING
    assert PurePosixPath("fryer", "run", "patterns.py") in HASHING


BY_LSOA = "derived.price_paid_by_lsoa"


def _derived_folder(*, tmp_path: Path, verify: str) -> Path:
    # The derived areas, with the proof level given, and the tables they read
    datasets = tmp_path / "datasets"
    datasets.mkdir()
    for name in ("land_registry.price_paid", "ons.postcode_directory"):
        (datasets / f"{name}.toml").write_text(
            (DATASETS / f"{name}.toml").read_text(encoding="utf-8")
        )
    declared = (DATASETS / f"{BY_LSOA}.toml").read_text(encoding="utf-8")
    (datasets / f"{BY_LSOA}.toml").write_text(
        declared.replace('\nbuild = "', f'\nverify = "{verify}"\nbuild = "', 1)
    )
    return datasets


def test_a_change_to_a_derived_build_rebuilds_as_its_proof_level_says(
    tmp_path: Path,
) -> None:
    graph = load_graph(directory=_derived_folder(tmp_path=tmp_path, verify="keys:1"))
    goldens = FixedGoldens(now_held={}, commits={"1" * 40: {}})
    then = declared_at(graph=graph, code=CODE, goldens=goldens, commit="1" * 40)
    source = tmp_path / "src"
    shutil.copytree(CODE.source / "fryer", source / "fryer")
    build = source / "fryer" / "derive" / "price_paid.py"
    build.write_text(f"{build.read_text(encoding='utf-8')}\nX = 1\n")
    now = declared_at(
        graph=graph,
        code=CODE.model_copy(update={"source": source}),
        goldens=goldens,
        commit=None,
    )

    output = against(ref="main", now=now, then=then)

    # The build's module is the derived asset's code, which the tables it
    # reads do not reach
    changes = {each.asset: each for each in output.assets}
    assert {
        asset for asset, each in changes.items() if each.expected != Expected.UNCHANGED
    } == {BY_LSOA}
    derived = changes[BY_LSOA]
    assert derived.changed == (LogicPart.CODE,)
    assert (derived.proof, derived.rebuilds) == ("keys:1", Rebuilds.DRAWN_KEYS)
    assert derived.upstream == ()

import shutil
import sys
import tomllib
import types
from pathlib import Path

import polars as pl
import pytest

from fryer.core.code_hash import reached_code
from fryer.core.declaration import Declaration
from fryer.core.graph import load_graph
from fryer.run.code import Code, UnsupportedError, code_hashes, derived_build
from tests.core.declarations import derived

SRC = Path(__file__).parents[2] / "src"
DATASETS = Path(__file__).parents[2] / "datasets"
BY_LSOA = "derived.price_paid_by_lsoa"
SALES = "land_registry.price_paid"
# A module of builds no checkout holds, put where an import finds it
SYNTHETIC = "fryer.derive.synthetic"


def _code(*, source: Path) -> Code:
    return Code(
        source=source,
        environment_hash="e" * 64,
        git_sha="0" * 40,
        git_dirty=False,
        image_digest=None,
    )


def _declared(*, build: str, reads: dict[str, str]) -> Declaration:
    text = derived(name="derived.sales_by_area", reads=reads).replace(
        'build = "fryer.derive.sales:by_area"', f'build = "{build}"', 1
    )
    return Declaration.model_validate(tomllib.loads(text))


def _refused(*, declaration: Declaration) -> str:
    with pytest.raises(UnsupportedError) as raised:
        derived_build(declaration=declaration)
    return str(raised.value)


def _synthetic(*, monkeypatch: pytest.MonkeyPatch, build: types.FunctionType) -> str:
    module = types.ModuleType(SYNTHETIC)
    setattr(module, build.__name__, build)
    monkeypatch.setitem(sys.modules, SYNTHETIC, module)
    return f"{SYNTHETIC}:{build.__name__}"


def by_area(*, sales: pl.LazyFrame, areas: pl.LazyFrame) -> pl.LazyFrame:
    return sales.join(areas, on="postcode")


def by_area_positionally(sales: pl.LazyFrame, areas: pl.LazyFrame) -> pl.LazyFrame:
    return sales.join(areas, on="postcode")


def test_a_build_is_given_each_input_by_the_name_of_its_asset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    build = derived_build(
        declaration=_declared(
            build=_synthetic(monkeypatch=monkeypatch, build=by_area),
            reads={"example.sales": "same", "example.areas": "latest"},
        )
    )
    sales = pl.LazyFrame({"postcode": ["QA1 1AA"], "price": [1]})
    areas = pl.LazyFrame({"postcode": ["QA1 1AA"], "area": ["E01999001"]})

    frame = build.frame(inputs={"example.sales": sales, "example.areas": areas})

    assert build.module == SYNTHETIC
    assert build.arguments == {"example.sales": "sales", "example.areas": "areas"}
    assert frame.collect().to_dicts() == [
        {"postcode": "QA1 1AA", "price": 1, "area": "E01999001"}
    ]


def test_price_paid_by_area_is_hashed_by_its_build_alone() -> None:
    hashes = code_hashes(
        graph=load_graph(directory=DATASETS), code=_code(source=SRC), assets=[BY_LSOA]
    )

    reached = reached_code(root=SRC, entries=("fryer.derive.price_paid",))
    assert hashes.tables[BY_LSOA].code_hash == reached.code_hash
    # What a derived key holds is decided by its build and by what it reads,
    # whose own code is in their content, not by how they were cleaned
    assert not [
        module
        for module in reached.modules
        if module.startswith(("fryer.clean", "fryer.store", "fryer.run"))
    ]


@pytest.mark.parametrize(
    ("module", "changes"),
    [("fryer/derive/price_paid.py", {BY_LSOA}), ("fryer/clean/cast.py", {SALES})],
    ids=["its own build", "the cleaning of what it reads"],
)
def test_a_change_of_code_changes_the_code_hash_of_what_it_builds(
    tmp_path: Path, module: str, changes: set[str]
) -> None:
    shutil.copytree(SRC / "fryer", tmp_path / "fryer")
    path = tmp_path / module
    path.write_text(path.read_text(encoding="utf-8") + "\nX = 1\n", encoding="utf-8")
    graph = load_graph(directory=DATASETS)

    before, after = (
        code_hashes(graph=graph, code=_code(source=source), assets=[BY_LSOA, SALES])
        for source in (SRC, tmp_path)
    )

    assert {
        asset
        for asset in (BY_LSOA, SALES)
        if before.tables[asset].code_hash != after.tables[asset].code_hash
    } == changes


@pytest.mark.parametrize(
    ("build", "expected"),
    [
        (
            "fryer.derive.nowhere:by_area",
            "names a build, fryer.derive.nowhere:by_area, that is not there",
        ),
        (
            "fryer.derive.price_paid:by_area",
            "names a build, fryer.derive.price_paid:by_area, that is not there",
        ),
        (
            "fryer.derive.price_paid:by_lsoa",
            "which must take only areas, sales, by keyword, as the inputs it reads",
        ),
    ],
    ids=["a module that is not there", "a function that is not there", "other inputs"],
)
def test_a_build_that_cannot_take_what_its_asset_reads_is_refused(
    build: str, expected: str
) -> None:
    declaration = _declared(
        build=build, reads={"example.sales": "same", "example.areas": "latest"}
    )

    assert expected in _refused(declaration=declaration)


def test_a_build_taking_its_inputs_by_position_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Two inputs by position could be given the wrong way round unseen
    declaration = _declared(
        build=_synthetic(monkeypatch=monkeypatch, build=by_area_positionally),
        reads={"example.sales": "same", "example.areas": "latest"},
    )

    assert "by keyword" in _refused(declaration=declaration)


def test_reads_that_cannot_each_be_given_by_name_are_refused() -> None:
    raw = _declared(
        build="fryer.derive.price_paid:by_lsoa",
        reads={"raw.example.sales": "same", "example.areas": "latest"},
    )
    twice = _declared(
        build="fryer.derive.price_paid:by_lsoa",
        reads={"example.sales": "same", "other.sales": "latest"},
    )

    assert "reads raw.example.sales, and a derived build reads tables only" in (
        _refused(declaration=raw)
    )
    assert "reads two assets of one name in different namespaces" in (
        _refused(declaration=twice)
    )

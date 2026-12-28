from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import DeclaredValidator
from fryer.core.graph import load_graph
from fryer.core.load import DeclarationError, load_declaration
from fryer.validate.attached import table_validators
from fryer.validate.published import PublishedFigure
from fryer.validate.reconciliation import LookupKeyUnique
from tests.core.declarations import DATASETS, DERIVED, write_declaration

if TYPE_CHECKING:
    from pathlib import Path

NAME = "derived.sales_by_area"
GRAPH = load_graph(directory=DATASETS)
# Every figure a declaration cites, with the asset it is of, which only a
# real build would otherwise judge, as no example holds a key one is of
CITED = [
    (asset, figure)
    for asset, declared in GRAPH.declarations.items()
    if declared.table is not None
    for figure in table_validators(table=declared.table, keys=declared.keys)
    if isinstance(figure, PublishedFigure)
]
LOOKUP = """
[[table.validators]]
name = "lookup_key_unique"
params = { lookup = "example.areas", columns = ["postcode"] }
"""


def _loaded(*, tmp_path: Path, validators: str) -> DeclaredValidator:
    path = write_declaration(directory=tmp_path, name=NAME, text=DERIVED + validators)
    table = load_declaration(path=path).table
    assert table is not None
    [declared] = table.validators
    return declared


def _problems(*, tmp_path: Path, validators: str) -> str:
    path = write_declaration(directory=tmp_path, name=NAME, text=DERIVED + validators)
    with pytest.raises(DeclarationError) as raised:
        load_declaration(path=path)
    return str(raised.value)


def test_a_validator_is_declared_with_its_parameters(tmp_path: Path) -> None:
    declared = _loaded(tmp_path=tmp_path, validators=LOOKUP)

    assert declared == DeclaredValidator(
        name="lookup_key_unique",
        params={"lookup": "example.areas", "columns": ("postcode",)},
    )


def test_a_declared_validator_is_attached_as_its_class_takes_it(
    tmp_path: Path,
) -> None:
    path = write_declaration(directory=tmp_path, name=NAME, text=DERIVED + LOOKUP)
    declaration = load_declaration(path=path)
    assert declaration.table is not None

    attached = table_validators(table=declaration.table, keys=declaration.keys)

    assert attached[-1] == LookupKeyUnique(
        lookup="example.areas", columns=("postcode",)
    )


def _labels(*, asset: str) -> dict[str, set[str]]:
    # The labels of each mapped column of the asset and of every asset it
    # reads, as price paid's property types are, by the column's name
    labels: dict[str, set[str]] = {}
    for each in (asset, *GRAPH.declarations[asset].reads):
        table = GRAPH.declarations[each].table
        for name, column in ({} if table is None else table.columns).items():
            if column.map is not None:
                labels.setdefault(name, set()).update(column.map.values())
    return labels


@pytest.mark.parametrize(
    ("asset", "figure"), CITED, ids=[figure.label for _, figure in CITED]
)
def test_each_figure_cited_reads_declared_columns_and_known_labels(
    asset: str, figure: PublishedFigure
) -> None:
    table = GRAPH.declarations[asset].table
    assert table is not None
    labels = _labels(asset=asset)

    assert figure.read_columns() <= set(table.columns)
    assert [
        condition
        for condition in figure.conditions()
        if condition.value not in labels.get(condition.column, {condition.value})
    ] == []


def test_price_paid_by_area_declares_its_reconciliations() -> None:
    declaration = load_declaration(path=DATASETS / "derived.price_paid_by_lsoa.toml")
    assert declaration.table is not None

    names = [each.name for each in declaration.table.validators]

    assert names == ["lookup_key_unique", "rows_conserved", "total_conserved"]


@pytest.mark.parametrize(
    ("validators", "expected"),
    [
        (
            '\n[[table.validators]]\nname = "row_count"\nparams = {}\n',
            "table.validators.0.name: row_count is not a validator of a built key:",
        ),
        (
            '\n[[table.validators]]\nname = "raw_not_html"\nparams = {}\n',
            "table.validators.0.name: raw_not_html is not a validator of a built key",
        ),
        (
            (
                '\n[[table.validators]]\nname = "rows_not_lost"\n'
                'params = { driving = "example.sales" }\n'
            ),
            "table.validators.0.params.max_loss: Field required",
        ),
        (
            (
                '\n[[table.validators]]\nname = "rows_not_lost"\n'
                'params = { driving = "example.sales", max_loss = 0.1, by = "x" }\n'
            ),
            "table.validators.0.params.by: Extra inputs are not permitted",
        ),
        (
            (
                '\n[[table.validators]]\nname = "row_count_bounds"\n'
                "params = { low = 9, high = 1 }\n"
            ),
            "table.validators.0.params: ",
        ),
        (
            '\n[[table.validators]]\nname = "Rows"\nparams = {}\n',
            "table.validators.0.name: 'Rows' is not a name",
        ),
    ],
    ids=[
        "a name that is no validator",
        "a validator of raw downloads",
        "a parameter missing",
        "a parameter it does not take",
        "parameters that do not agree",
        "a name that is not one word",
    ],
)
def test_a_declared_validator_its_class_refuses_is_refused_as_the_file_loads(
    tmp_path: Path, validators: str, expected: str
) -> None:
    assert expected in _problems(tmp_path=tmp_path, validators=validators)


def test_every_declared_validator_refused_is_listed_at_once(tmp_path: Path) -> None:
    validators = (
        '\n[[table.validators]]\nname = "row_count"\nparams = {}\n'
        '\n[[table.validators]]\nname = "rows_not_lost"\n'
        'params = { driving = "example.sales" }\n'
    )

    problems = _problems(tmp_path=tmp_path, validators=validators)

    assert "table.validators.0.name" in problems
    assert "table.validators.1.params.max_loss" in problems

from datetime import UTC, date, datetime
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.ui.conditions import (
    Condition,
    ConditionError,
    Operator,
    conditions_of,
    filtered,
    param_of,
)
from fryer.ui.relation import connected, fetched, relation_of
from tests.ui.large_space import DECLARED, LIMITS, Query, sales, stored

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.ui.conditions import Value


@pytest.mark.parametrize(
    ("asked", "condition"),
    [
        (
            {"kind.equals": ["flat"]},
            Condition(column="kind", operator=Operator.EQUALS, values=("flat",)),
        ),
        (
            {"kind.in": ["flat", "house"]},
            Condition(column="kind", operator=Operator.IN, values=("flat", "house")),
        ),
        (
            {"street.contains": ["lane"]},
            Condition(column="street", operator=Operator.CONTAINS, values=("lane",)),
        ),
        (
            {"price.from": ["100000"]},
            Condition(column="price", operator=Operator.FROM, values=(100_000,)),
        ),
        (
            {"share.below": ["0.5"]},
            Condition(column="share", operator=Operator.BELOW, values=(0.5,)),
        ),
        (
            {"new.equals": ["true"]},
            Condition(column="new", operator=Operator.EQUALS, values=(True,)),
        ),
        (
            {"new.equals": ["false"]},
            Condition(column="new", operator=Operator.EQUALS, values=(False,)),
        ),
        (
            {"date.up_to": ["2020-03-01"]},
            Condition(
                column="date", operator=Operator.UP_TO, values=(date(2020, 3, 1),)
            ),
        ),
        (
            {"seen.above": ["2020-03-01T02:00:00+00:00"]},
            Condition(
                column="seen",
                operator=Operator.ABOVE,
                values=(datetime(2020, 3, 1, 2, tzinfo=UTC),),
            ),
        ),
    ],
)
def test_a_condition_is_read_from_the_address_as_its_column_holds_it(
    asked: dict[str, list[str]], condition: Condition
) -> None:
    [read] = conditions_of(params=Query(asked), columns=DECLARED)

    assert read == condition
    assert dict([param_of(condition=read)]) == asked


def test_parameters_naming_no_operator_are_not_conditions() -> None:
    asked = Query({"file": ["explore.py"], "sort": ["-price"], "kind.sorted": ["x"]})

    assert conditions_of(params=asked, columns=DECLARED) == ()


@pytest.mark.parametrize(
    ("asked", "said"),
    [
        ({"colour.equals": ["red"]}, "no column of the asset"),
        ({"street.from": ["A"]}, "cannot be asked from"),
        ({"shape.equals": ["x"]}, "cannot be asked equals"),
        ({"price.from": ["1", "2"]}, "takes one value, not 2"),
        ({"price.from": ["cheap"]}, "is not one"),
        ({"price.from": [str(2**63)]}, "is not one"),
        ({"price.from": ["9" * 40]}, "is not one"),
        ({"price.in": ["1", "9" * 40]}, "is not one"),
        ({"new.equals": ["yes"]}, "is not one"),
        ({"date.from": ["2020-13-01"]}, "is not one"),
    ],
)
def test_a_condition_the_asset_cannot_answer_is_refused_not_dropped(
    asked: dict[str, list[str]], said: str
) -> None:
    with pytest.raises(ConditionError) as raised:
        conditions_of(params=Query(asked), columns=DECLARED)

    assert said in str(raised.value)


@pytest.mark.parametrize(
    ("conditions", "ids"),
    [
        ((), ["a1", "a2", "a3", "a4", "b1", "b2", "b3"]),
        (
            (Condition(column="kind", operator=Operator.EQUALS, values=("flat",)),),
            ["a1", "b1"],
        ),
        (
            (
                Condition(
                    column="kind", operator=Operator.IN, values=("flat", "bungalow")
                ),
            ),
            ["a1", "b1", "b2"],
        ),
        (
            (Condition(column="street", operator=Operator.CONTAINS, values=("HIGH",)),),
            ["a1", "a4"],
        ),
        (
            (
                Condition(
                    column="street", operator=Operator.CONTAINS, values=("o'brien",)
                ),
            ),
            ["a2"],
        ),
        (
            (Condition(column="price", operator=Operator.FROM, values=(250_000,)),),
            ["a2", "a3", "a4", "b1"],
        ),
        (
            (Condition(column="price", operator=Operator.ABOVE, values=(250_000,)),),
            ["a4", "b1"],
        ),
        (
            (Condition(column="price", operator=Operator.UP_TO, values=(250_000,)),),
            ["a1", "a2", "a3", "b3"],
        ),
        (
            (Condition(column="price", operator=Operator.BELOW, values=(250_000,)),),
            ["a1", "b3"],
        ),
        (
            (
                Condition(
                    column="date", operator=Operator.FROM, values=(date(2020, 1, 20),)
                ),
                Condition(
                    column="date", operator=Operator.BELOW, values=(date(2021, 2, 28),)
                ),
            ),
            ["a2", "a3", "b1"],
        ),
    ],
)
def test_the_rows_kept_are_those_every_condition_holds_of(
    tmp_path: Path, conditions: tuple[Condition, ...], ids: list[str]
) -> None:
    relation = sales(root=tmp_path, connection=connected(limits=LIMITS))

    kept = fetched(relation=filtered(relation=relation, conditions=conditions))

    assert kept["id"].to_list() == ids


@pytest.mark.parametrize("whole", [-(2**63), 2**63 - 1])
def test_a_whole_number_is_read_to_the_ends_of_the_column_s_range(
    tmp_path: Path, whole: int
) -> None:
    relation = sales(root=tmp_path, connection=connected(limits=LIMITS))
    conditions = conditions_of(
        params=Query({"price.up_to": [str(whole)]}), columns=DECLARED
    )

    kept = fetched(relation=filtered(relation=relation, conditions=conditions))

    assert kept.height == (0 if whole < 0 else 6)


@pytest.mark.parametrize(
    ("asked", "kept"),
    [
        ({"seen.below": ["2020-07-01T01:00:00"]}, ["a"]),
        ({"seen.below": ["2020-07-01T01:00:00+01:00"]}, []),
        ({"seen.from": ["2020-07-01T00:30:00"]}, ["a", "b"]),
    ],
)
def test_a_time_given_without_a_zone_is_read_in_utc_as_the_store_keeps_it(
    tmp_path: Path, asked: dict[str, list[str]], kept: list[str]
) -> None:
    # Half past midnight in UTC, which a session in London's summer time
    # would read as half past one
    seen = pl.DataFrame(
        {
            "id": ["a", "b"],
            "seen": [
                datetime(2020, 7, 1, 0, 30, tzinfo=UTC),
                datetime(2020, 7, 1, 12, tzinfo=UTC),
            ],
        }
    )
    relation = relation_of(
        connection=connected(limits=LIMITS),
        root=tmp_path,
        contents=stored(root=tmp_path, frames=[seen], key="id", digits={}),
    )
    conditions = conditions_of(params=Query(asked), columns=DECLARED)

    read = fetched(relation=filtered(relation=relation, conditions=conditions))

    assert read["id"].to_list() == kept


@pytest.mark.parametrize(
    ("value", "written"),
    [
        ("a b", "a b"),
        (3, "3"),
        (0.5, "0.5"),
        (True, "true"),
        (date(2020, 1, 2), "2020-01-02"),
    ],
)
def test_a_value_is_written_back_as_the_address_gives_it(
    value: Value, written: str
) -> None:
    condition = Condition(column="any", operator=Operator.EQUALS, values=(value,))

    assert param_of(condition=condition) == ("any.equals", [written])

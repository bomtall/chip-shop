import polars as pl
import pytest
from hypothesis import given
from hypothesis import strategies as st
from polars.testing import assert_frame_equal

from fryer.clean.error import CleanError
from fryer.clean.rename import rename_columns

# Without a !, so a name with one added is new
NAMES = st.text(
    alphabet=st.characters(codec="utf-8", exclude_characters="!"),
    min_size=1,
    max_size=8,
)


@given(
    names=st.lists(NAMES, min_size=1, max_size=6, unique=True),
    data=st.data(),
)
def test_renaming_keeps_the_values_and_the_order_of_columns(
    names: list[str], data: st.DataObject
) -> None:
    renamed = data.draw(
        st.lists(st.booleans(), min_size=len(names), max_size=len(names))
    )
    new = [
        f"{name}!" if flag else name for name, flag in zip(names, renamed, strict=True)
    ]
    frame = pl.LazyFrame({name: [str(position)] for position, name in enumerate(names)})

    result = rename_columns(
        frame=frame,
        names={
            old: fresh for old, fresh in zip(names, new, strict=True) if old != fresh
        },
    )

    assert_frame_equal(
        result.collect(),
        pl.DataFrame({name: [str(position)] for position, name in enumerate(new)}),
    )


def test_a_name_not_in_the_table_is_refused() -> None:
    frame = pl.LazyFrame({"Sale ID": ["1"]})

    with pytest.raises(CleanError) as raised:
        rename_columns(frame=frame, names={"Sale Id": "id", "Area": "area"})

    assert "Sale Id, Area not in the table, so cannot be renamed" in str(raised.value)


@pytest.mark.parametrize(
    "names",
    [{"Sale ID": "price"}, {"Sale ID": "id", "Price": "id"}],
    ids=["onto a kept column", "two onto one"],
)
def test_a_rename_that_makes_two_columns_one_name_is_refused(
    names: dict[str, str],
) -> None:
    frame = pl.LazyFrame({"Sale ID": ["1"], "Price": ["2"], "price": ["3"]})

    with pytest.raises(CleanError) as raised:
        rename_columns(frame=frame, names=names)

    assert "renaming would make more than one column named" in str(raised.value)

import polars as pl
import pytest
from hypothesis import given
from hypothesis import strategies as st

from fryer.clean.codes import map_codes

CODES = st.dictionaries(st.text(max_size=3), st.text(), min_size=1)


def _mapped(*, text: list[str | None], codes: dict[str, str]) -> list[str | None]:
    frame = pl.LazyFrame({"value": text}, schema={"value": pl.String})
    return (
        frame.select(map_codes(column="value", codes=codes))
        .collect()["value"]
        .to_list()
    )


@given(data=st.data(), codes=CODES)
def test_each_code_becomes_its_label_and_a_null_stays_null(
    data: st.DataObject, codes: dict[str, str]
) -> None:
    text = data.draw(st.lists(st.none() | st.sampled_from(sorted(codes))))

    assert _mapped(text=text, codes=codes) == [
        None if code is None else codes[code] for code in text
    ]


@given(data=st.data(), codes=CODES)
def test_a_code_the_declaration_does_not_list_fails_the_build(
    data: st.DataObject, codes: dict[str, str]
) -> None:
    unknown = data.draw(st.text().filter(lambda code: code not in codes))

    with pytest.raises(pl.exceptions.InvalidOperationError):
        _mapped(text=[*sorted(codes), unknown], codes=codes)

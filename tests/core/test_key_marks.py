from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import Source
from fryer.core.key_marks import KeyMarks, key_marks_of
from fryer.core.sheet_layout import LayoutError

if TYPE_CHECKING:
    from collections.abc import Mapping

FETCH = {
    "fetch": "http_publications",
    "hosts": ["data.example.org"],
    "terms": "https://data.example.org/terms",
}
# What a refusal of the param as written says it is
SAYS = "a key column, a colon, then the mark its fields may end with, as org_code: *"


def _source(*, params: Mapping[str, str | float | bool]) -> Source:
    return Source.model_validate({**FETCH, "params": params})


def test_a_source_without_key_marks_reads_its_keys_as_written() -> None:
    assert key_marks_of(source=_source(params={"media_type": "text/csv"})) is None


@pytest.mark.parametrize(
    "written", ["org_code: *", "org_code:*", " org_code :  * "], ids=str
)
def test_key_marks_name_a_column_and_its_mark_whatever_the_spaces(
    written: str,
) -> None:
    marks = key_marks_of(source=_source(params={"key_marks": written}))

    assert marks == KeyMarks(column="org_code", mark="*")


@pytest.mark.parametrize("mark", ["†", "#", "^"], ids=str)
def test_a_mark_is_any_one_character_that_is_no_letter_or_digit(mark: str) -> None:
    marks = key_marks_of(source=_source(params={"key_marks": f"code: {mark}"}))

    assert marks == KeyMarks(column="code", mark=mark)


@pytest.mark.parametrize(
    "mark",
    ["A", "é", "1", "²", "**", "*A", "[note 1]"],
    ids=[
        "a letter",
        "an accented letter",
        "a digit",
        "a superscript digit",
        "the mark twice",
        "a mark and a letter",
        "a note",
    ],
)
def test_a_mark_a_key_could_end_with_itself_is_refused(mark: str) -> None:
    # A letter or digit could be a key's own last character, and a longer mark
    # could overlap a key ending with its start, as ** would read RWW*** as
    # RWW*, so either would read a key less a character of its own
    with pytest.raises(LayoutError) as raised:
        key_marks_of(source=_source(params={"key_marks": f"code: {mark}"}))

    assert (
        f"params.key_marks gives the mark {mark}, where a mark is one character"
        " that is no letter, digit or space, so no key is read less a character"
        " of its own"
    ) in str(raised.value)


@pytest.mark.parametrize(
    "written",
    ["org_code *", ": *", "org_code:", "org_code: ", "org_code: *; site_code: *"],
    ids=["no colon", "no column", "no mark", "a blank mark", "two columns"],
)
def test_key_marks_not_one_column_and_one_mark_are_refused(written: str) -> None:
    with pytest.raises(LayoutError) as raised:
        key_marks_of(source=_source(params={"key_marks": written}))

    assert (
        f"params.key_marks is {SAYS}, one column and one mark, as the reader"
        f" keeps one mark in one flag: {written}"
    ) in str(raised.value)


@pytest.mark.parametrize("written", [True, 1, ""], ids=["a flag", "a number", "empty"])
def test_key_marks_that_are_no_text_are_refused(*, written: str | float | bool) -> None:
    with pytest.raises(LayoutError) as raised:
        key_marks_of(source=_source(params={"key_marks": written}))

    assert f"params.key_marks is text: {SAYS}" in str(raised.value)

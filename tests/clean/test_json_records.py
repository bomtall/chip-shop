import polars as pl
import pytest

from fryer.clean.error import CleanError
from fryer.clean.json_records import TextRecords


def _frame(*records: object) -> pl.DataFrame:
    read = TextRecords()
    for record in records:
        read.add(record=record)
    return read.frame()


def test_each_record_is_a_row_of_its_fields_as_text() -> None:
    frame = _frame(
        {"code": "QM", "count": 3, "share": 0.1, "open": True, "note": None},
        {"code": "QN", "count": -12, "share": 1e20, "open": False, "note": "x"},
    )

    assert frame.schema == pl.Schema(dict.fromkeys(frame.columns, pl.String))
    assert frame.rows() == [
        ("QM", "3", "0.1", "true", None),
        ("QN", "-12", "1e+20", "false", "x"),
    ]


def test_an_object_is_read_as_a_field_for_each_of_its_members() -> None:
    frame = _frame(
        {"country": {"id": "QM", "value": "Synthetic Economy A"}, "date": "2025"},
        {"date": "2024", "country": {"value": "Synthetic Economy A", "id": "QM"}},
    )

    assert frame.columns == ["country.id", "country.value", "date"]
    assert frame.row(1) == ("QM", "Synthetic Economy A", "2024")


def test_objects_within_objects_are_read_to_their_values() -> None:
    frame = _frame({"a": {"b": {"c": 1}, "d": {}}})

    assert frame.columns == ["a.b.c"]


@pytest.mark.parametrize(
    ("second", "refusal"),
    [
        pytest.param(
            {"code": "QN"}, "a record's fields are not those of the first", id="fewer"
        ),
        pytest.param(
            {"code": "QN", "country": {"id": "QN", "region": "x"}},
            "a record's fields are not those of the first",
            id="a member more",
        ),
        pytest.param(
            {"code": "QN", "country": {"id": ["QN"]}},
            "a property holds a list or an object, not a value",
            id="a list",
        ),
        pytest.param(["QN"], "a record is not a JSON object", id="not an object"),
    ],
)
def test_a_record_not_read_as_the_first_is_refused(
    second: object, refusal: str
) -> None:
    with pytest.raises(CleanError) as raised:
        _frame({"code": "QM", "country": {"id": "QM"}}, second)

    assert refusal in str(raised.value)


def test_a_field_written_both_ways_is_refused_not_read_once() -> None:
    with pytest.raises(CleanError) as raised:
        _frame({"country.id": "QM", "country": {"id": "QN"}})

    assert "a record holds country.id twice" in str(raised.value)


def test_no_records_are_refused() -> None:
    with pytest.raises(CleanError) as raised:
        _frame()

    assert "the pages hold no records" in str(raised.value)

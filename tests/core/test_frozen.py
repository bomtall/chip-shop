import pytest
from pydantic import ValidationError

from fryer.core.frozen import FrozenModel


class _Point(FrozenModel):
    x: int
    y: int


def test_no_field_can_be_reassigned() -> None:
    point = _Point(x=1, y=2)

    for name in _Point.model_fields:
        with pytest.raises(ValidationError) as raised:
            setattr(point, name, 3)
        assert "Instance is frozen" in str(raised.value)


def test_an_unknown_field_is_refused() -> None:
    with pytest.raises(ValidationError) as raised:
        _Point.model_validate({"x": 1, "y": 2, "z": 3})

    assert "z\n  Extra inputs are not permitted" in str(raised.value)


def test_a_subclass_keeps_the_rules() -> None:
    class Labelled(_Point):
        label: str

    with pytest.raises(ValidationError) as raised:
        Labelled.model_validate({"x": 1, "y": 2, "label": "a", "z": 3})

    assert "Extra inputs are not permitted" in str(raised.value)

from typing import TYPE_CHECKING

import pytest
from pydantic import ValidationError

from fryer.validate.validator import ValidatorName
from tests.examples.corrupted import (
    Caught,
    Found,
    Variant,
    judged,
    variant_files,
    variants,
)
from tests.examples.golden import SOURCED, fixtures

if TYPE_CHECKING:
    from pathlib import Path

KEYS = [(asset, key) for asset in SOURCED for key in fixtures(asset=asset)]
VARIANTS = [
    pytest.param(asset, variant, id=f"{asset}-{variant.name}")
    for asset in SOURCED
    for variant in variants(asset=asset)
]
NULL_PRICE = Caught(validator=ValidatorName.NOT_NULL, column_name="price")


@pytest.mark.parametrize("asset", SOURCED)
def test_each_variant_of_an_example_has_its_file_and_its_fixture_key(
    asset: str,
) -> None:
    listed = variants(asset=asset)

    assert sorted(variant.name for variant in listed) == list(
        variant_files(asset=asset)
    )
    assert {variant.key for variant in listed} <= set(fixtures(asset=asset))


def _lines(*, path: Path) -> set[bytes]:
    # Bytes, since a variant may be in no text encoding at all; a folder's are
    # those of every file in it
    files = [path] if path.is_file() else [p for p in path.rglob("*") if p.is_file()]
    return {line for each in files for line in each.read_bytes().splitlines()}


def _shared(*, variant: Path, fixture: Path) -> int:
    return len(_lines(path=variant) & _lines(path=fixture))


@pytest.mark.parametrize(("asset", "variant"), VARIANTS)
def test_each_variant_is_made_from_the_fixture_key_it_names(
    asset: str, variant: Variant
) -> None:
    # It is judged against that key's fixture, so a variant listed under
    # another key is judged against the wrong one. One written from nothing,
    # such as an error page, shares no line with any
    made_from = variant_files(asset=asset)[variant.name]
    shared = {
        key: _shared(variant=made_from, fixture=fixture)
        for key, fixture in fixtures(asset=asset).items()
    }

    assert shared[variant.key] == max(shared.values())


@pytest.mark.parametrize(("asset", "key"), KEYS)
def test_each_key_of_an_example_passes_every_check(
    tmp_path: Path, asset: str, key: str
) -> None:
    # So whatever a variant fails, its defect failed
    raw = fixtures(asset=asset)[key]

    found = judged(asset=asset, key=key, published=raw, raw=raw, location=tmp_path)

    assert found == Found(failed=frozenset(), build_error=None)


@pytest.mark.parametrize(("asset", "variant"), VARIANTS)
def test_each_variant_is_caught_by_what_it_declares(
    tmp_path: Path, asset: str, variant: Variant
) -> None:
    found = judged(
        asset=asset,
        key=variant.key,
        published=fixtures(asset=asset)[variant.key],
        raw=variant_files(asset=asset)[variant.name],
        location=tmp_path,
    )

    assert found.failed == frozenset(variant.caught_by)
    if variant.build_error is None:
        assert found.build_error is None
    else:
        assert found.build_error is not None
        assert variant.build_error in found.build_error


@pytest.mark.parametrize(
    ("caught_by", "build_error"),
    [
        pytest.param((), None, id="by nothing"),
        pytest.param((NULL_PRICE,), "refused", id="by both"),
    ],
)
def test_a_variant_is_caught_one_way(
    caught_by: tuple[Caught, ...], build_error: str | None
) -> None:
    with pytest.raises(ValidationError) as raised:
        Variant(
            name="a_defect", key="2024", caught_by=caught_by, build_error=build_error
        )

    assert "is caught by its checks or by the build, one of them" in str(raised.value)


def test_a_variant_names_each_check_once() -> None:
    with pytest.raises(ValidationError) as raised:
        Variant(name="a_defect", key="2024", caught_by=(NULL_PRICE, NULL_PRICE))

    assert "names a check more than once" in str(raised.value)

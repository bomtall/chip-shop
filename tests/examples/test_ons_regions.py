from typing import TYPE_CHECKING

import pytest

from tests.examples.golden import build, every_key, fixtures, read_golden

if TYPE_CHECKING:
    from pathlib import Path

ASSET = "ons.regions_december_2023"
# No region's code is in E99, so no fixture row can be a real region
FAKE_CODE = "E99"
FAKE_NAME = "Synthetic Region "
FAKE_ID = "00000000-0000-4000-8000-"


def test_the_fixture_has_no_real_rows() -> None:
    regions = every_key(asset=ASSET)

    assert all(code.startswith(FAKE_CODE) for code in regions["code"])
    assert all(name.startswith(FAKE_NAME) for name in regions["name"])
    assert all(each.startswith(FAKE_ID) for each in regions["global_id"])


def test_every_region_of_the_fixture_has_a_shape() -> None:
    regions = every_key(asset=ASSET)

    assert regions["geometry"].null_count() == 0
    assert regions.drop("geometry").null_count().sum_horizontal().item() == 0


@pytest.mark.parametrize("key", list(fixtures(asset=ASSET)))
def test_a_moved_corner_changes_the_hash(tmp_path: Path, key: str) -> None:
    original = fixtures(asset=ASSET)[key]
    changed = tmp_path / original.name
    text = original.read_text(encoding="utf-8")
    # The first longitude, moved in its last digit wherever it is written, so
    # the ring it starts still ends where it starts
    start = text.index('"coordinates":[[[') + len('"coordinates":[[[')
    longitude = text[start : text.index(",", start)]
    moved = longitude[:-1] + ("2" if longitude.endswith("1") else "1")
    changed.write_text(text.replace(longitude, moved), encoding="utf-8")

    content = build(asset=ASSET, key=key, raw=changed, location=tmp_path / "store")

    assert content != read_golden(asset=ASSET).content[key]

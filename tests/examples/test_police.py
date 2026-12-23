from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.validate.validator import ValidatorName
from tests.examples.corrupted import Caught, Found, judged
from tests.examples.golden import build, collected, every_key, fixtures, read_golden
from tests.examples.zipped import overlaid, served

if TYPE_CHECKING:
    from pathlib import Path

ASSET = "police.street_crime"
# No crime id starts with so many zeros, no LSOA is numbered from 99000, and no
# place is called Fixtureton, so no fixture row can be a real one
FAKE_ID = "0" * 56
FAKE_LSOAS = ("E0199", "W0199")
FAKE_PLACE = "Fixtureton "
FAKE_STREETS = (
    "Example Street",
    "Synthetic Road",
    "Fixture Lane",
    "Sample Avenue",
    "Test Close",
    "Placeholder Way",
)
# The source's columns, without the two the reader adds
SOURCE_COLUMNS = (
    "id_crime",
    "month",
    "reported_by",
    "falls_within",
    "longitude",
    "latitude",
    "location",
    "lsoa_code",
    "lsoa_name",
    "crime_type",
    "last_outcome_category",
    "context",
)


def test_the_fixture_has_no_real_rows() -> None:
    crimes = every_key(asset=ASSET)

    assert all(each.startswith(FAKE_ID) for each in crimes["id_crime"].drop_nulls())
    assert all(each.startswith(FAKE_LSOAS) for each in crimes["lsoa_code"].drop_nulls())
    assert all(each.startswith(FAKE_PLACE) for each in crimes["lsoa_name"].drop_nulls())
    located = crimes.filter(pl.col("location") != "No Location")["location"]
    assert all(each.endswith(FAKE_STREETS) for each in located)


@pytest.mark.parametrize("key", list(fixtures(asset=ASSET)))
def test_each_key_holds_only_the_street_crime_of_its_month(key: str) -> None:
    # Its archive holds other months, and other kinds of data, beside it
    crimes = collected(asset=ASSET, key=key, raw=fixtures(asset=ASSET)[key])

    assert {each.strftime("%Y-%m") for each in crimes["month"]} == {key}
    assert all(
        member.startswith(f"{key}/") and member.endswith("-street.csv")
        for member in crimes["member"]
    )


def test_a_row_has_no_key_but_where_it_was_read() -> None:
    # Anti-social behaviour has no crime id, a crime id can be given to more
    # than one row, and whole rows repeat, as they do in the source
    crimes = every_key(asset=ASSET)
    crime_types = crimes.filter(pl.col("id_crime").is_null())["crime_type"]

    assert set(crime_types) == {"anti_social_behaviour"}
    assert (
        crimes.filter(pl.col("id_crime").is_not_null())["id_crime"]
        .is_duplicated()
        .any()
    )
    assert crimes.select(SOURCE_COLUMNS).is_duplicated().any()
    assert not crimes.select("member", "row").is_duplicated().any()


def test_a_change_to_one_field_of_the_fixture_changes_its_hash(
    tmp_path: Path,
) -> None:
    fixture = fixtures(asset=ASSET)["2024-05"]
    member = "2024-05/2024-05-merseyside-street.csv"
    changed = tmp_path / "variant" / "2024-05"
    (changed / member).parent.mkdir(parents=True)
    text = (fixture / member).read_text(encoding="utf-8")
    (changed / member).write_text(
        text.replace("Example Street", "Sample Avenue", 1), encoding="utf-8"
    )

    content = build(
        asset=ASSET,
        key="2024-05",
        raw=overlaid(variant=changed, fixture=fixture, into=tmp_path),
        location=tmp_path / "store",
    )

    assert content != read_golden(asset=ASSET).content["2024-05"]


def test_a_download_cut_off_is_quarantined(tmp_path: Path) -> None:
    fixture = fixtures(asset=ASSET)["2024-05"]
    folder = tmp_path / "zipped"
    folder.mkdir()
    archive = served(raw=fixture, into=folder)
    data = archive.read_bytes()
    # Most of it, so its size alone does not give it away
    cut = tmp_path / "cut.zip"
    cut.write_bytes(data[: len(data) * 3 // 4])

    found = judged(
        asset=ASSET,
        key="2024-05",
        published=fixture,
        raw=cut,
        location=tmp_path,
    )

    assert found == Found(
        failed=frozenset(
            {
                Caught(validator=ValidatorName.RAW_ZIP_MEMBERS),
                Caught(validator=ValidatorName.RAW_ZIP_FIELD_COUNT),
            }
        ),
        build_error=None,
    )

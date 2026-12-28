from dataclasses import replace
from datetime import date
from typing import TYPE_CHECKING

import marimo as mo
import polars as pl
import pytest

from fryer.cli.checkout import DATASETS
from fryer.ui import crime
from fryer.ui.areas import OUTLINES, REGIONS
from fryer.ui.crime_page import (
    TITLE,
    Picked,
    StreetCrime,
    counted_as,
    held_text,
    published_so_far,
    region_picker,
    seasons,
    so_far,
    street_crime,
    street_crime_page,
    type_picker,
    year_picker,
    year_text,
)
from fryer.ui.published import Outcome
from tests.ui.crime_space import YEARS, crime_space
from tests.ui.space import Page, chart_specs, page_text, read, sample_space
from tests.ui.test_crime import LONDON, TYPES, busy_julys, by_region_of
from tests.ui.test_dashboard import Address

if TYPE_CHECKING:
    from pathlib import Path

# The newest year of the examples' crimes, which the page sums up first
NEWEST = max(YEARS)
BURGLARY = Picked(
    region=LONDON,
    crime_type="burglary",
    year=2024,
    region_name="London",
    type_name="Burglary",
    counted="crimes of burglary",
    so_far=None,
)


@pytest.fixture(scope="module")
def space(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return crime_space(folder=tmp_path_factory.mktemp("crime"))


def _numbers(
    *, commonest: crime.Commonest | None, change: float | None
) -> crime.YearInNumbers:
    return crime.YearInNumbers(
        year=2024,
        crimes=1_200,
        every=4_800,
        asb=300,
        months=12,
        forces=2,
        commonest=commonest,
        change=change,
        forces_compared=1,
    )


def _drawn(*, asked: Address, space: Path) -> str:
    street = street_crime(root=space, datasets=DATASETS)
    return read(drawn=_page(street=street, asked=asked))


def _page(*, street: StreetCrime | None, asked: Address) -> mo.Html:
    return street_crime_page(
        street=street,
        region=region_picker(street=street, params=asked),
        crime_type=type_picker(street=street, params=asked),
        year=year_picker(street=street, params=asked),
    )


def test_a_space_without_the_aggregates_has_no_street_crime(tmp_path: Path) -> None:
    # The sample export publishes sales, but no aggregate of crime
    street = street_crime(root=sample_space(folder=tmp_path), datasets=DATASETS)

    page = read(
        drawn=street_crime_page(street=street, region=None, crime_type=None, year=None)
    )

    assert street is None
    assert f"No street crime is published yet: it needs {crime.BY_REGION}" in page


def test_a_space_no_run_has_published_has_no_street_crime(tmp_path: Path) -> None:
    assert street_crime(root=tmp_path, datasets=DATASETS) is None
    assert region_picker(street=None, params=Address()) is None
    assert type_picker(street=None, params=Address()) is None
    assert year_picker(street=None, params=Address()) is None


def test_the_view_is_picked_from_what_is_published(space: Path) -> None:
    street = street_crime(root=space, datasets=DATASETS)

    region = region_picker(street=street, params=Address())
    crime_type = type_picker(street=street, params=Address())
    year = year_picker(street=street, params=Address())

    assert region is not None
    assert crime_type is not None
    assert year is not None
    # The directory example's English postcodes are in a synthetic region
    assert region.options == {
        "England and Wales": "K04000001",
        "E12999001": "E12999001",
        "Wales": "W92000004",
    }
    # Every type police.uk names, as its declaration maps them
    assert list(crime_type.options)[:3] == [
        crime.ALL_CRIMES_NAME,
        "Anti-social behaviour",
        "Bicycle theft",
    ]
    assert street is not None
    assert len(crime_type.options) == len(street.types) + 1
    assert list(year.options) == sorted(YEARS, reverse=True)
    assert (region.value, crime_type.value, year.value) == (
        "K04000001",
        crime.ALL_CRIMES,
        NEWEST,
    )


def test_the_page_sums_up_the_view_picked_from_the_aggregates(space: Path) -> None:
    street = street_crime(root=space, datasets=DATASETS)
    assert street is not None

    page = _drawn(
        asked=Address(region="W92000004", type="violence_and_sexual_offences"),
        space=space,
    )

    assert "Wales in 2014" in page
    assert "crimes of violence and sexual offences were recorded" in page
    assert f"<code>{crime.BY_LSOA}</code>: 2 keys, 2013 to 2014" in page
    assert "<code>police.street_crime</code> 13 keys, 2013-12 to 2014-12" in page
    assert "Violence and sexual offences by region in 2014" in page
    assert "a season needs two years of months" in page
    assert "Violence and sexual offences by force in 2014" in page
    assert "South Wales Police" in page
    assert "Where crime concentrates" in page
    assert "Outcomes as first published in 2014" in page
    assert "Checked against published work" in page
    assert page.count(f"<td>{Outcome.NOT_PUBLISHED}</td>") == len(street.compared)
    assert "Licence: OGL-3.0." in page


def test_anti_social_behaviour_has_no_outcome(space: Path) -> None:
    page = _drawn(asked=Address(type=crime.ASB), space=space)

    assert "incidents of anti-social behaviour were recorded" in page
    assert "None of the incidents of anti-social behaviour has an outcome" in page


def test_the_dashboard_runs_as_marimo_runs_it(
    space: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = page_text(page=Page.CRIME, root=space, monkeypatch=monkeypatch)

    assert TITLE.removeprefix("# ") in text
    assert f"England and Wales in {NEWEST}" in text


def test_a_snapshot_without_the_outlines_draws_no_map(space: Path) -> None:
    street = street_crime(root=space, datasets=DATASETS)
    assert street is not None
    unoutlined = replace(street, outlines=None, areas=None)
    asked = Address()

    page = read(
        drawn=street_crime_page(
            street=unoutlined,
            region=region_picker(street=unoutlined, params=asked),
            crime_type=type_picker(street=unoutlined, params=asked),
            year=year_picker(street=unoutlined, params=asked),
        )
    )

    assert f"the snapshot holds no {REGIONS} {OUTLINES} to outline them" in page


@pytest.mark.parametrize(
    ("crime_type", "type_name", "counted"),
    [
        (crime.ALL_CRIMES, crime.ALL_CRIMES_NAME, "crimes"),
        (crime.ASB, "Anti-social behaviour", "incidents of anti-social behaviour"),
        ("robbery", "Robbery", "crimes of robbery"),
    ],
)
def test_what_a_type_counts_is_said_as_people_say_it(
    crime_type: str, type_name: str, counted: str
) -> None:
    assert counted_as(crime_type=crime_type, type_name=type_name) == counted


@pytest.mark.parametrize(
    ("change", "said"),
    [
        (None, "Nothing of 2023 is published here to set them against like for like"),
        (0.0, "in both years, they were as many."),
        (0.125, "they rose 12.5%."),
        (-0.25, "they fell 25.0%."),
    ],
)
def test_a_year_is_set_against_the_year_before(change: float | None, said: str) -> None:
    text = year_text(
        numbers=_numbers(commonest=None, change=change), picked=BURGLARY, types=TYPES
    )

    assert "## London in 2024" in text
    assert "In the 12 months of 2024 published, by 2 forces, 1,200 crimes of" in text
    assert "burglary were recorded, 25.0% of every crime there." in text
    assert "Beside them, 300 incidents of anti-social behaviour" in text
    assert said in text


def test_every_crime_is_said_with_its_commonest_type() -> None:
    every = replace(BURGLARY, crime_type=crime.ALL_CRIMES, counted="crimes")
    commonest = crime.Commonest(crime_type="drugs", share=0.5)

    text = year_text(
        numbers=_numbers(commonest=commonest, change=None), picked=every, types=TYPES
    )

    assert "1,200 crimes were recorded, the commonest drugs, 50.0% of them." in text


def test_a_year_with_nothing_of_the_type_says_so() -> None:
    text = year_text(numbers=None, picked=BURGLARY, types=TYPES)

    assert (
        text == "## London in 2024\n\nNo crimes of burglary in 2024 are published here."
    )


def test_a_type_no_area_had_is_said_to_be_in_none() -> None:
    held = crime.Concentration(
        frame=pl.DataFrame({"crime_type": ["drugs"], "half": [0.5], "top": [1.0]}),
        lsoas=2,
    )

    text = held_text(held=held, picked=BURGLARY)

    assert text.endswith("in London in 2024, none had any crimes of burglary.")


def test_the_seasons_are_drawn_once_two_years_of_months_are_published() -> None:
    days = crime.per_day(
        by_region=by_region_of(rows=busy_julys()), region=LONDON, crime_type="burglary"
    )

    drawn = seasons(days=days, picked=BURGLARY)

    text = read(drawn=mo.vstack(drawn))
    assert "Burglary in London is most above the trend in July, by 84.6%" in text
    assert "most below it in January, by 7.7%." in text
    assert "Burglary against the trend, by month" in text


def test_a_year_police_uk_is_still_publishing_says_so_wherever_it_is_drawn(
    space: Path,
) -> None:
    street = street_crime(root=space, datasets=DATASETS)
    assert street is not None
    # As police.uk holds the newest year before its last two months
    newest = int(NEWEST)
    frame = street.by_region.frame.filter(pl.col("month") < date(newest, 11, 1))
    partial = replace(street, by_region=replace(street.by_region, frame=frame))

    drawn = _page(street=partial, asked=Address())

    said = published_so_far(year=newest, months=10)
    assert f"In the 10 months of {newest} published so far, by" in read(drawn=drawn)
    specs = chart_specs(drawn=drawn)
    for title in (
        f"All crimes by region in {newest}",
        f"All crimes by force in {newest}",
        f"The LSOAs holding half of each type in {newest}",
        f"Outcomes as first published in {newest}",
    ):
        assert specs[title]["title"]["subtitle"].endswith(f"; {said}")


def test_only_the_newest_year_short_of_months_is_still_being_published(
    space: Path,
) -> None:
    street = street_crime(root=space, datasets=DATASETS)
    assert street is not None

    # The newest year of the examples is whole, and the first archive's year,
    # of December alone, is as whole as police.uk holds it
    assert [so_far(street=street, year=int(year)) for year in YEARS] == [None, None]
    assert "so far" not in _drawn(asked=Address(), space=space)


def test_a_year_still_being_published_is_said_to_hold_the_months_published() -> None:
    assert published_so_far(year=2026, months=10) == (
        "2026 holds only the 10 months police.uk has published so far"
    )
    text = year_text(
        numbers=replace(_numbers(commonest=None, change=None), months=10),
        picked=replace(BURGLARY, so_far=published_so_far(year=2024, months=10)),
        types=TYPES,
    )

    assert "In the 10 months of 2024 published so far, by 2 forces" in text

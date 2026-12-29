import html
import json
from dataclasses import replace
from datetime import date
from typing import TYPE_CHECKING

import marimo as mo
import polars as pl
import pytest

from fryer.cli.checkout import DATASETS
from fryer.store.exported import exported
from fryer.store.interface import StoreError
from fryer.ui import crime, dashboard
from fryer.ui.areas import OUTLINES, REGIONS
from fryer.ui.crime_page import (
    COVERAGE_WORDS,
    CRIME,
    EVERY_CRIME,
    INCIDENT,
    TITLE,
    CountedAs,
    Coverage,
    Picked,
    StreetCrime,
    counted_as,
    coverage_of,
    held_text,
    many,
    number_of,
    region_picker,
    seasons,
    shortfall,
    street_crime,
    street_crime_page,
    type_picker,
    year_picker,
    year_text,
    years_offered,
)
from fryer.ui.published import Outcome
from fryer.ui.snapshot import Published, Snapshot, newest_snapshot, published
from tests.derive.regions import LONDON, WALES
from tests.ui.crime_space import YEARS, crime_space
from tests.ui.dashboard_space import without_objects
from tests.ui.space import Page, chart_specs, page_text, read, sample_space
from tests.ui.test_crime import TYPES, Counted, busy_julys, by_region_of
from tests.ui.test_dashboard import CONTENT, Address

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.declaration import AssetName
    from fryer.store.exported import Exported

# The newest year of the examples' crimes, which the page sums up first,
# and the first, of December alone, the first key's month
NEWEST, FIRST = max(YEARS), min(YEARS)
BURGLARY = Picked(
    region=LONDON,
    crime_type="burglary",
    year=2024,
    region_name="London",
    type_name="Burglary",
    counted=CountedAs(noun=CRIME, of_type=" of burglary"),
    months=12,
    newest=False,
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
        months_compared=12,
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
    assert "In the 12 months of 2014 published, 1 force recorded 12 crimes of" in page
    assert "violence and sexual offences, 50.0% of every crime there" in page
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

    assert "3 forces recorded 36 incidents of anti-social behaviour, which" in page
    assert "None of the incidents of anti-social behaviour has an outcome" in page


def test_anti_social_behaviour_is_counted_in_incidents_wherever_it_is_drawn(
    space: Path,
) -> None:
    street = street_crime(root=space, datasets=DATASETS)

    specs = chart_specs(drawn=_page(street=street, asked=Address(type=crime.ASB)))

    for title, measure in (
        (f"Anti-social behaviour by region in {NEWEST}", "Incidents"),
        ("Anti-social behaviour, a day, and the trend", "Incidents a day"),
        (f"Anti-social behaviour by force in {NEWEST}", "Incidents"),
    ):
        written = json.dumps(specs[title])
        assert f'"title": "{measure}"' in written
        assert "Crimes" not in written
    assert "each month's incidents a day" in json.dumps(
        specs["Anti-social behaviour, a day, and the trend"]
    )
    # Every crime together never counts it, so is still of crimes
    assert '"title": "Crimes"' in json.dumps(specs["Crimes each month"])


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
    ("crime_type", "type_name", "counted", "one"),
    [
        (crime.ALL_CRIMES, crime.ALL_CRIMES_NAME, "crimes", "1 crime"),
        (
            crime.ASB,
            "Anti-social behaviour",
            "incidents of anti-social behaviour",
            "1 incident of anti-social behaviour",
        ),
        ("robbery", "Robbery", "crimes of robbery", "1 crime of robbery"),
    ],
)
def test_what_a_type_counts_is_said_as_people_say_it(
    crime_type: str, type_name: str, counted: str, one: str
) -> None:
    said = counted_as(crime_type=crime_type, type_name=type_name)

    assert html.unescape(many(counted=said)) == counted
    assert html.unescape(number_of(value=1, counted=said)) == one
    assert html.unescape(number_of(value=1_200, counted=said)) == f"1,200 {counted}"
    assert (said == EVERY_CRIME) is (crime_type == crime.ALL_CRIMES)
    assert (said.noun == INCIDENT) is (crime_type == crime.ASB)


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
    assert "In the 12 months of 2024 published, 2 forces recorded 1,200 crimes" in text
    assert "of burglary, 25.0% of every crime there, and beside them 300" in text
    assert "incidents of anti-social behaviour, which police.uk lists" in text
    assert said in text


def test_a_whole_year_is_set_against_the_whole_year_before() -> None:
    text = year_text(
        numbers=_numbers(commonest=None, change=0.125), picked=BURGLARY, types=TYPES
    )

    assert (
        "Against the same 12 months of 2023, of the 1 force that supplied every"
        " month compared in both years, they rose 12.5%."
    ) in text


def test_a_year_set_against_fewer_months_says_how_many() -> None:
    # As 2014 against 2013, of which only December is read
    numbers = replace(_numbers(commonest=None, change=0.125), months_compared=1)

    text = year_text(numbers=numbers, picked=BURGLARY, types=TYPES)

    assert "Against the same 1 month of 2023, all both years hold here, of" in text
    assert "Against the same 12 months" not in text


def test_the_examples_newest_year_is_set_against_the_first_s_december(
    space: Path,
) -> None:
    page = _drawn(asked=Address(), space=space)

    assert f"Against the same 1 month of {FIRST}, all both years hold here" in page


def test_counts_of_one_are_written_as_one() -> None:
    numbers = replace(
        _numbers(commonest=None, change=0.125),
        crimes=1,
        asb=1,
        months=1,
        forces=1,
        months_compared=1,
    )

    text = year_text(
        numbers=numbers,
        picked=replace(BURGLARY, months=1),
        types=TYPES,
    )

    assert "In the 1 month of 2024 read here, 1 force recorded 1 crime of" in text
    assert "beside them 1 incident of anti-social behaviour" in text


def test_every_crime_is_said_with_its_commonest_type() -> None:
    every = replace(BURGLARY, crime_type=crime.ALL_CRIMES, counted=EVERY_CRIME)
    commonest = crime.Commonest(crime_type="drugs", share=0.5)

    text = year_text(
        numbers=_numbers(commonest=commonest, change=None), picked=every, types=TYPES
    )

    assert "1,200 crimes, the commonest drugs, 50.0% of them, and beside" in text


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
    assert "Each month here rests on the median of the 2 years it has a trend" in text
    assert "Burglary in London is most above the trend in July, by 84.6%" in text
    assert "most below it in January, by 7.7%." in text
    assert "Burglary against the trend, by month" in text
    assert chart_specs(drawn=mo.vstack(drawn))["Burglary against the trend, by month"][
        "title"
    ]["subtitle"].startswith(
        "In London, each month's ratio to the trend in the median of the 2 years"
    )


def test_a_season_of_one_year_a_month_is_not_called_a_median() -> None:
    rows = [
        Counted(month=date(2014 + n // 12, n % 12 + 1, 1), crimes=10 + n % 12)
        for n in range(24)
    ]
    days = crime.per_day(
        by_region=by_region_of(rows=rows), region=LONDON, crime_type="burglary"
    )

    text = read(drawn=mo.vstack(seasons(days=days, picked=BURGLARY)))

    assert "Each month here rests on the one year it has a trend in." in text
    assert "median of the" not in text


def test_the_seasons_method_is_said_as_it_is() -> None:
    # Of a year of months, too few for a season
    days = crime.per_day(
        by_region=by_region_of(rows=busy_julys()[:12]),
        region=LONDON,
        crime_type="burglary",
    )

    text = read(drawn=mo.vstack(seasons(days=days, picked=BURGLARY)))

    assert "divided by the trend through them, the centred average" in text
    assert "a simpler measure than the X11ARIMA adjustment of Hird and" in text
    assert "Home Office" not in text


def test_a_year_police_uk_is_still_publishing_says_so_wherever_it_is_drawn(
    space: Path,
) -> None:
    street = street_crime(root=space, datasets=DATASETS)
    assert street is not None
    # As police.uk holds the newest year before its last two months, which
    # each aggregate's key of it was built from
    newest = int(NEWEST)
    partial = replace(
        street,
        by_region=_built_from_first(published=street.by_region, year=newest, months=10),
        by_lsoa=_built_from_first(published=street.by_lsoa, year=newest, months=10),
        by_outcome=_built_from_first(
            published=street.by_outcome, year=newest, months=10
        ),
    )

    drawn = _page(street=partial, asked=Address())

    said = f"{newest} holds only the 10 months police.uk has published so far"
    assert f"In the 10 months of {newest} published so far, 3 forces" in read(
        drawn=drawn
    )
    _said_wherever_drawn(drawn=drawn, year=newest, said=said)


def test_an_older_year_short_of_months_says_so_wherever_it_is_drawn(
    space: Path,
) -> None:
    # The first key is December 2013, so 2013 holds that month alone, though
    # its archive holds the 36 months to it
    drawn = _page(
        street=street_crime(root=space, datasets=DATASETS), asked=Address(year=FIRST)
    )

    said = (
        f"{FIRST} holds only the 1 month of it read here, though police.uk"
        " publishes the whole year"
    )
    assert f"In the 1 month of {FIRST} read here, 2 forces recorded" in read(
        drawn=drawn
    )
    _said_wherever_drawn(drawn=drawn, year=int(FIRST), said=said)


def test_a_whole_year_is_said_to_lack_nothing(space: Path) -> None:
    page = _drawn(asked=Address(), space=space)

    assert f"In the 12 months of {NEWEST} published, 3 forces" in page
    assert "so far" not in page
    assert "read here" not in page


def _built_from_first(*, published: Published, year: int, months: int) -> Published:
    # As if its key of the year had been built from the year's first months
    # alone, the rows of the rest left out
    inputs = published.built_from[str(year)]
    first = inputs[crime.STREET_CRIME][:months]
    frame = (
        published.frame.filter(pl.col("month") < date(year, months + 1, 1))
        if "month" in published.frame.collect_schema()
        else published.frame
    )
    return replace(
        published,
        frame=frame,
        built_from={
            **published.built_from,
            str(year): {**inputs, crime.STREET_CRIME: first},
        },
    )


def _without(*, published: Published, year: int) -> Published:
    # As if a check held its key of the year, which no version was published
    # of before
    key = str(year)
    held = (
        pl.col("month").dt.year()
        if "month" in published.frame.collect_schema()
        else pl.col("year")
    )
    return replace(
        published,
        keys={each: content for each, content in published.keys.items() if each != key},
        frame=published.frame.filter(held != year),
        built_from={
            each: inputs for each, inputs in published.built_from.items() if each != key
        },
    )


@pytest.mark.parametrize(
    ("aggregate", "section", "unsaid"),
    [
        ("by_outcome", "Outcomes as first published", "has an outcome here"),
        ("by_lsoa", "Where crime concentrates", "Of the 0 LSOAs"),
    ],
)
def test_a_year_whose_key_a_check_holds_is_said_to_be_unpublished(
    space: Path, aggregate: str, section: str, unsaid: str
) -> None:
    street = street_crime(root=space, datasets=DATASETS)
    assert street is not None
    held = _without(published=getattr(street, aggregate), year=int(NEWEST))
    asked = Address(type="burglary")

    drawn = _page(street=replace(street, **{aggregate: held}), asked=asked)

    page = read(drawn=drawn)
    said = (
        f"Key {NEWEST} of <code>{held.asset}</code> is not published here, as a"
        " check may hold it, so nothing of it is shown."
    )
    assert page.count(said) == 1
    assert page.index(section) < page.index(said)
    assert unsaid not in page
    assert f"In the 12 months of {NEWEST} published, 3 forces" in page


def _held_by_a_check(
    *, space: Path, held: str, monkeypatch: pytest.MonkeyPatch
) -> StreetCrime:
    # The dashboard as it reads a space where a check holds the newest key
    # of one aggregate, of which no version was published before
    def published_but_held(
        *, root: Path, exported: Exported, snapshot: Snapshot, asset: AssetName
    ) -> Published | None:
        found = published(root=root, exported=exported, snapshot=snapshot, asset=asset)
        if found is None or asset != held:
            return found
        return _without(published=found, year=int(NEWEST))

    # As the loader every dashboard shares reads each asset
    monkeypatch.setattr(dashboard, "published", published_but_held)
    street = street_crime(root=space, datasets=DATASETS)
    assert street is not None
    return street


@pytest.mark.parametrize("asset", crime.AGGREGATES)
def test_every_year_any_aggregate_publishes_a_key_of_is_offered(
    space: Path, asset: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    street = _held_by_a_check(space=space, held=asset, monkeypatch=monkeypatch)

    assert street.years == (NEWEST, FIRST)
    held = {
        crime.BY_REGION: street.by_region,
        crime.BY_LSOA: street.by_lsoa,
        crime.BY_OUTCOME: street.by_outcome,
    }[asset]
    assert list(held.keys) == [FIRST]


def test_a_year_only_one_aggregate_publishes_is_offered() -> None:
    def aggregate(*, asset: str, keys: tuple[str, ...]) -> Published:
        return Published(
            asset=asset,
            keys=dict.fromkeys(keys, CONTENT),
            frame=pl.LazyFrame(),
            built_from={},
            built_with={},
        )

    offered = years_offered(
        by_region=aggregate(asset=crime.BY_REGION, keys=("2013",)),
        by_lsoa=aggregate(asset=crime.BY_LSOA, keys=("2013",)),
        by_outcome=aggregate(asset=crime.BY_OUTCOME, keys=("2013", "2014")),
    )

    assert offered == ("2014", "2013")


def test_a_year_whose_regions_key_a_check_holds_is_still_offered(
    space: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The other aggregates publish it, so it is picked, and the counts of
    # crimes say their key is not published
    held = _held_by_a_check(space=space, held=crime.BY_REGION, monkeypatch=monkeypatch)

    drawn = _page(street=held, asked=Address())

    page = read(drawn=drawn)
    said = (
        f"Key {NEWEST} of <code>{crime.BY_REGION}</code> is not published here,"
        " as a check may hold it, so nothing of it is shown."
    )
    assert page.count(said) == len(("the year", "the forces"))
    specs = chart_specs(drawn=drawn)
    assert f"All crimes by region in {NEWEST}" not in specs
    assert f"All crimes by force in {NEWEST}" not in specs
    assert f"Outcomes as first published in {NEWEST}" in specs


def test_an_older_version_of_an_aggregate_says_the_months_it_was_built_from(
    space: Path,
) -> None:
    # As readers see the outcomes' key built from ten months, a check holding
    # the version of twelve, while the crimes are counted from all twelve
    street = street_crime(root=space, datasets=DATASETS)
    assert street is not None
    older = _built_from_first(published=street.by_outcome, year=int(NEWEST), months=10)

    drawn = _page(street=replace(street, by_outcome=older), asked=Address())

    specs = chart_specs(drawn=drawn)
    assert specs[f"Outcomes as first published in {NEWEST}"]["title"][
        "subtitle"
    ].endswith(
        f"; from the 10 months of {NEWEST} key {NEWEST} of {crime.BY_OUTCOME} was"
        f" built from, not the 12 of {crime.BY_REGION}'s"
    )
    # The rest, of the regions' and the LSOAs' keys of twelve, lack nothing
    for title in (
        f"All crimes by region in {NEWEST}",
        f"The LSOAs holding half of each type in {NEWEST}",
    ):
        assert ";" not in specs[title]["title"]["subtitle"].partition("table")[2]


def test_other_is_said_to_hold_no_further_action_where_a_year_has_it(
    space: Path,
) -> None:
    street = street_crime(root=space, datasets=DATASETS)
    assert street is not None
    # As police.uk wrote outcomes until March 2014
    unsplit = pl.LazyFrame(
        {
            "year": [int(NEWEST)],
            "region_code": [WALES],
            "crime_type": ["burglary"],
            "last_outcome_category": [crime.NO_FURTHER_ACTION],
            "crimes": [7],
        },
        schema=street.by_outcome.frame.collect_schema(),
    )
    older = replace(
        street.by_outcome, frame=pl.concat([street.by_outcome.frame, unsplit])
    )
    title = f"Outcomes as first published in {NEWEST}"

    specs = chart_specs(
        drawn=_page(street=replace(street, by_outcome=older), asked=Address())
    )

    assert specs[title]["title"]["subtitle"].endswith(
        "; Other holds 7 crimes of \u201cNo further action at this time\u201d,"
        " police.uk's wording to March 2014, most of which it later split out as"
        " \u201cInvestigation complete; no suspect identified\u201d"
    )
    unsaid = chart_specs(drawn=_page(street=street, asked=Address()))
    assert "No further action" not in unsaid[title]["title"]["subtitle"]


def _said_wherever_drawn(*, drawn: mo.Html, year: int, said: str) -> None:
    specs = chart_specs(drawn=drawn)
    for title in (
        f"All crimes by region in {year}",
        f"All crimes by force in {year}",
        f"The LSOAs holding half of each type in {year}",
        f"Outcomes as first published in {year}",
    ):
        assert specs[title]["title"]["subtitle"].endswith(f"; {said}")


@pytest.mark.parametrize(
    ("months", "newest", "coverage", "words"),
    [
        (12, True, Coverage.WHOLE, "published"),
        (12, False, Coverage.WHOLE, "published"),
        (10, True, Coverage.SO_FAR, "published so far"),
        (1, False, Coverage.IN_PART, "read here"),
    ],
)
def test_a_year_is_held_whole_so_far_or_in_part(
    months: int, *, newest: bool, coverage: Coverage, words: str
) -> None:
    assert coverage_of(months=months, newest=newest) == coverage
    assert COVERAGE_WORDS[coverage] == words
    short = shortfall(year=2024, months=months, newest=newest)
    assert (short is None) is (coverage == Coverage.WHOLE)


def test_the_page_reads_the_aggregates_and_never_the_crimes_they_count(
    space: Path, tmp_path: Path
) -> None:
    # The space again, without the objects of what the page does not show,
    # the crimes and the directory among them, so a read of any would fail
    root = without_objects(
        space=space, kept=(*crime.AGGREGATES, REGIONS), to=tmp_path / "space"
    )
    found = exported(root=root)
    snapshot = newest_snapshot(exported=found)
    assert snapshot is not None
    with pytest.raises(StoreError):
        published(
            root=root, exported=found, snapshot=snapshot, asset=crime.STREET_CRIME
        )

    page = _drawn(asked=Address(region=WALES), space=root)

    assert f"Wales in {NEWEST}" in page
    assert f"All crimes by region in {NEWEST}" in page

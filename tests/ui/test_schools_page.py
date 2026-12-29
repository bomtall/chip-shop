from dataclasses import replace
from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.cli.checkout import DATASETS
from fryer.derive.schools import Headline, Sector, percentile_of
from fryer.store.exported import exported
from fryer.store.interface import StoreError
from fryer.ui.areas import OUTLINES, REGIONS
from fryer.ui.published import Outcome
from fryer.ui.schools import BY_AREA, PERCENTILES, RESULTS, SchoolInYear, year_label
from fryer.ui.schools_page import (
    SMALL,
    TITLE,
    Picked,
    Schools,
    caveats_text,
    council_picker,
    measure_picker,
    persistence_text,
    provisional_text,
    regions_text,
    school_picker,
    school_text,
    schools_page,
    schools_view,
    year_picker,
)
from fryer.ui.snapshot import newest_snapshot, published
from fryer.validate.published import Condition
from tests.ui.dashboard_space import without_objects
from tests.ui.schools_space import schools_space
from tests.ui.space import Page, chart_specs, page_text, read, sample_space
from tests.ui.test_dashboard import Address
from tests.ui.test_schools import AREAS, NEWEST, SCHOOLS

if TYPE_CHECKING:
    from pathlib import Path

    import marimo as mo

# The example's council, the one the directory example places in a region
COUNCIL = "E10999001"
# Its highest ranked school, open in every year of the example
FIRST = "999101"
# The region the directory example places the council in, named by its code
REGION = "E12999001"
# What the page says after a title or a line of the example's newest year,
# whose figures are provisional
PROVISIONAL = f"; {provisional_text(years=(NEWEST,))}"


@pytest.fixture(scope="module")
def space(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return schools_space(folder=tmp_path_factory.mktemp("schools"))


@pytest.fixture(scope="module")
def view(space: Path) -> Schools:
    found = schools_view(root=space, datasets=DATASETS)
    assert found is not None
    return found


def _page(*, view: Schools, asked: Address) -> str:
    return read(drawn=_drawn(view=view, asked=asked))


def _drawn(*, view: Schools, asked: Address) -> mo.Html:
    council = council_picker(view=view, params=asked)
    return schools_page(
        view=view,
        measure=measure_picker(view=view, params=asked),
        year=year_picker(view=view, params=asked),
        council=council,
        school=school_picker(view=view, council=council, params=asked),
    )


FOUND = SchoolInYear(
    name="Example School 1",
    school_type="Community school",
    sector=Sector.MAINSTREAM,
    council="Example County",
    region="North East",
    provisional=False,
    pupils=120,
    value=51.25,
    percentile=0.8,
    ranked=3_000,
    beaten=2_399,
    tied=1,
)


PICKED = Picked(measure=Headline.ATTAINMENT8, year=NEWEST, urn=1)


def test_a_space_without_the_aggregates_has_no_schools(tmp_path: Path) -> None:
    # The sample export publishes neither aggregate
    view = schools_view(root=sample_space(folder=tmp_path), datasets=DATASETS)

    page = read(
        drawn=schools_page(
            view=view, measure=None, year=None, council=None, school=None
        )
    )

    assert view is None
    assert f"No school results are published yet: they need {PERCENTILES}" in page


def test_a_space_no_run_has_published_has_no_schools(tmp_path: Path) -> None:
    assert schools_view(root=tmp_path, datasets=DATASETS) is None
    assert measure_picker(view=None, params=Address()) is None
    assert year_picker(view=None, params=Address()) is None
    assert council_picker(view=None, params=Address()) is None
    assert school_picker(view=None, council=None, params=Address()) is None


def test_the_pickers_offer_what_is_published(view: Schools) -> None:
    asked = Address()
    council = council_picker(view=view, params=asked)
    school = school_picker(view=view, council=council, params=asked)
    year = year_picker(view=view, params=asked)
    measure = measure_picker(view=view, params=asked)

    assert council is not None
    assert school is not None
    assert year is not None
    assert measure is not None
    assert council.options == {"Example County": COUNCIL}
    assert list(school.options)[:2] == ["Example School 101", "Example School 102"]
    assert list(year.options) == ["2025/26", "2024/25", "2023/24"]
    assert (measure.value, year.value, council.value, school.value) == (
        Headline.ATTAINMENT8,
        "2026",
        COUNCIL,
        FIRST,
    )


def test_the_page_follows_the_school_picked_from_the_aggregates(
    view: Schools,
) -> None:
    page = _page(
        view=view,
        asked=Address(measure="engmath_5", year="2025", school="999102"),
    )

    assert "<h2" in page
    assert "Example School 102 in 2024/25" in page
    assert "Its Grade 5 or above in English and maths was 45.0%" in page
    assert f"<code>{PERCENTILES}</code>: key 2.0.2" in page
    assert f"<code>{BY_AREA}</code>: key 2.0.2" in page
    assert f"<code>{REGIONS}</code>: 2 keys, BSC to BUC" in page
    assert "Grade 5 or above in English and maths by region in 2024/25" in page
    assert "the one region with any" in page
    assert "Where the schools of each fifth in 2023/24 were in 2024/25" in page
    assert "No Progress 8 is published for 2024/25 and 2025/26." in page
    # The example is made to give the published figures, its one key the
    # real data's
    assert page.count(f"<td>{Outcome.WITHIN}</td>") == len(view.compared)
    # A score as declared, and a share of pupils as one, each with its range
    assert "<td>46.2</td>" in page
    assert "<td>45.3 to 47.1</td>" in page
    assert "<td>46.30%</td>" in page
    assert "<td>45.40% to 47.20%</td>" in page
    assert "Licence: OGL-3.0." in page


def test_a_measure_no_school_has_that_year_is_said_to_be_unpublished(
    view: Schools,
) -> None:
    page = _page(view=view, asked=Address(measure="progress8"))

    assert "No school's Progress 8 is published for 2025/26." in page
    assert "No school was ranked on Progress 8 in 2025/26." in page
    assert "Progress 8 is ranked in no two years running here" in page


def test_a_school_not_open_in_the_year_picked_says_so(view: Schools) -> None:
    page = _page(view=view, asked=Address(year="2026", school="999107"))

    assert "Example School 107 in 2025/26" in page
    assert "No results of it are published for 2025/26." in page


def test_a_snapshot_without_the_outlines_draws_no_map(view: Schools) -> None:
    page = _page(view=replace(view, outlines=None, areas=None), asked=Address())

    assert f"the snapshot holds no {REGIONS} {OUTLINES} to outline them" in page


@pytest.mark.parametrize(
    ("changed", "said"),
    [
        (
            {},
            (
                "Its Attainment 8 was 51.2, at a percentile of 80.0% among the 3,000"
                " schools ranked on it that year: it did better than 2,399 of them,"
                " and as well as 1 besides itself."
            ),
        ),
        ({}, "Community school. It had 120 pupils at the end of key stage 4."),
        (
            {"sector": Sector.SPECIAL},
            "It is not ranked: only state-funded mainstream schools are ranked",
        ),
        (
            {"value": None, "percentile": None},
            "Its Attainment 8 of 2025/26 is not published: the tables hold back",
        ),
        (
            {"value": None, "percentile": None, "ranked": 0},
            "No school's Attainment 8 is published for 2025/26.",
        ),
        ({"region": None}, "In Example County, of the type"),
        (
            {"provisional": True},
            "Community school. 2025/26's figures are provisional, to be revised.",
        ),
        (
            {"provisional": True, "pupils": None},
            "Community school. 2025/26's figures are provisional, to be revised.",
        ),
        ({"pupils": None}, "Example County, in North East, of the type"),
    ],
)
def test_a_school_s_year_is_said_as_its_figures_allow(
    changed: dict[str, object], said: str
) -> None:
    found = replace(FOUND, **changed)

    text = school_text(name="Example School 1", found=found, picked=PICKED)

    assert text.startswith("## Example School 1 in 2025/26\n\n")
    assert said in text
    assert ("It had 120 pupils" in text) == ("pupils" not in changed)
    assert ("provisional" in text) == ("provisional" in changed)


def test_regions_are_said_from_highest_to_lowest() -> None:
    regions = pl.DataFrame(
        {
            "code": ["E12000001", "E12000007"],
            "region": ["North East", "London"],
            "median": [0.4, 0.7],
        }
    )

    text = regions_text(
        regions=regions, named="Attainment 8", year="2025/26", provisional=""
    )

    assert text.endswith(
        "highest in London, at 70.0%, and lowest in North East, at 40.0%."
    )


@pytest.mark.parametrize("held", [1, 2])
def test_the_regions_of_a_provisional_year_say_so(held: int) -> None:
    regions = pl.DataFrame(
        {
            "code": ["E12000001", "E12000007"],
            "region": ["North East", "London"],
            "median": [0.4, 0.7],
        }
    ).head(held)

    text = regions_text(
        regions=regions, named="Attainment 8", year="2025/26", provisional=PROVISIONAL
    )

    assert text.endswith(f"40.0%{PROVISIONAL}.")


def test_ranks_followed_through_years_are_listed_with_their_fifths(
    view: Schools,
) -> None:
    synthetic = replace(view, schools=SCHOOLS, areas_ranked=AREAS)

    text = persistence_text(view=synthetic, measure=Headline.ATTAINMENT8, year=2024)

    # Of one school alone, there is no correlation to give
    assert "2023/24 to 2024/25: of 2 schools, their percentiles correlated" in text
    assert (
        f"2024/25 to 2025/26: of 1 schools, 0.0% stayed in the same fifth{PROVISIONAL}."
        in text
    )
    # No pair ends in 2023/24, so the newest is shown
    assert "Where the schools of each fifth in 2024/25 were in 2025/26" in text
    assert "<td>&#8212;</td>" in text


def test_the_caveats_say_what_the_years_shown_lack(view: Schools) -> None:
    final = replace(view, schools=SCHOOLS.with_columns(provisional=pl.lit(value=False)))

    text = caveats_text(view=final, picked=PICKED)

    assert "Only the years the declared data set holds are here, 2023/24 to" in text
    assert "No Progress 8 is published for 2023/24 and 2024/25 and 2025/26." in text
    assert "Progress measures will not be published" in text
    assert "provisional" not in text
    assert "1 special and 0 independent schools" in text
    assert "1 mainstream schools have no Attainment 8 that year." in text
    # However many pupils a school ranked has
    assert SMALL in text


def test_the_dashboard_runs_as_marimo_runs_it(
    space: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = page_text(page=Page.SCHOOLS, root=space, monkeypatch=monkeypatch)

    assert TITLE.removeprefix("# ") in text
    assert "Example School 101 in 2025/26" in text


def test_years_with_every_measure_need_no_word_on_what_they_lack(
    view: Schools,
) -> None:
    every = SCHOOLS.with_columns(
        pl.col("attainment8_percentile").alias(percentile_of(measure=measure))
        for measure in Headline
    )

    text = caveats_text(view=replace(view, schools=every), picked=PICKED)

    assert "is published for" not in text
    assert "Progress measures will not be published" not in text


@pytest.mark.parametrize(("year", "provisional"), [("2026", True), ("2025", False)])
def test_a_year_of_provisional_figures_says_so_wherever_it_is_drawn(
    view: Schools, year: str, *, provisional: bool
) -> None:
    # Of the year picked: the schools ranked, the school's own year, the
    # regions' medians, mapped and in both their tables, and the fifths
    # followed into it
    drawn = _drawn(view=view, asked=Address(year=year))
    page = read(drawn=drawn)
    label = year_label(year=int(year))

    assert (f"ranked on Attainment 8{PROVISIONAL}." in page) is provisional
    regional = page.partition("the one region with any: ")[2].partition("</")[0]
    assert regional.endswith(f"%{PROVISIONAL}.") is provisional
    own = f"Community school. {provisional_text(years=(NEWEST,))}."
    assert (own in page) is provisional
    subtitle = chart_specs(drawn=drawn)[f"Attainment 8 by region in {label}"]["title"][
        "subtitle"
    ]
    assert subtitle.endswith(PROVISIONAL) is provisional
    assert (f"by region in {label}{PROVISIONAL}" in page) is provisional
    assert (f"by council in {label}, in {REGION}{PROVISIONAL}" in page) is provisional
    assert (f"were in {label}{PROVISIONAL}:" in page) is provisional


def test_figures_over_the_years_say_which_are_provisional(view: Schools) -> None:
    # The school's percentile and its figures each year, and each pair of
    # years followed, whichever year is picked; the 2025/26 figures checked
    drawn = _drawn(view=view, asked=Address(year="2024"))
    page = read(drawn=drawn)
    path = chart_specs(drawn=drawn)["Attainment 8: the school's percentile each year"]

    assert path["title"]["subtitle"].endswith(PROVISIONAL)
    assert f"The school's figures each year{PROVISIONAL}" in page
    assert (
        "2024/25 to 2025/26: of 3 schools, their percentiles correlated at 0.87, and"
        f" 33.3% stayed in the same fifth{PROVISIONAL}." in page
    )
    assert "and 66.7% stayed in the same fifth." in page
    newest = Condition(column="year", value=str(NEWEST))
    labels = [each.figure.label for each in view.compared]
    of_newest = [
        each.figure.label for each in view.compared if newest in each.figure.where
    ]
    assert of_newest
    assert all("provisional" in each for each in of_newest)
    assert all(f"<td>{each}</td>" in page for each in labels)
    assert sum("provisional" in each for each in labels) == len(of_newest)


@pytest.mark.parametrize(
    ("school", "said"),
    [
        (
            FIRST,
            (
                "at a percentile of 83.3% among the 3 schools ranked on it that"
                " year: it did better than 2 of them, and as well as 0 besides itself."
            ),
        ),
        # Tied with the third school, whose percentile is its own
        (
            "999102",
            (
                "at a percentile of 33.3% among the 3 schools ranked on it that"
                " year: it did better than 0 of them, and as well as 1 besides itself."
            ),
        ),
    ],
)
def test_a_school_s_percentile_is_said_beside_the_schools_it_did_better_than(
    view: Schools, school: str, said: str
) -> None:
    page = _page(view=view, asked=Address(school=school))

    assert said in page


def test_the_page_reads_the_aggregates_and_never_the_results_they_rank(
    space: Path, tmp_path: Path
) -> None:
    # The space again, without the objects of what the page does not show,
    # the results and the directory among them, so a read of any would fail;
    # the results' declaration alone is read, for the names of its types
    root = without_objects(
        space=space, kept=(PERCENTILES, BY_AREA, REGIONS), to=tmp_path / "space"
    )
    found = exported(root=root)
    snapshot = newest_snapshot(exported=found)
    assert snapshot is not None
    with pytest.raises(StoreError):
        published(root=root, exported=found, snapshot=snapshot, asset=RESULTS)

    view = schools_view(root=root, datasets=DATASETS)
    assert view is not None
    page = _page(view=view, asked=Address())

    assert "Example School 101 in 2025/26" in page
    assert "Attainment 8 by region in 2025/26" in page
    assert "Where the schools of each fifth in 2024/25 were in 2025/26" in page

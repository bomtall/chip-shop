import html
from dataclasses import replace
from typing import TYPE_CHECKING

import marimo as mo
import polars as pl
import pytest

from fryer.cli.checkout import DATASETS
from fryer.store.exported import exported
from fryer.store.interface import StoreError
from fryer.ui import collisions as figures
from fryer.ui.areas import OUTLINES, REGIONS
from fryer.ui.charts import CATEGORICAL
from fryer.ui.collisions import (
    AGGREGATES,
    BY_CIRCUMSTANCE,
    BY_REGION,
    NIGHT_AGAINST_DAY,
    Ratios,
    YearInNumbers,
)
from fryer.ui.collisions_page import (
    TITLE,
    Collisions,
    circumstances_text,
    collisions,
    collisions_page,
    lost_text,
    ratios_table,
    region_picker,
    reporting_text,
    unplaced_text,
    year_picker,
    year_text,
    years_text,
)
from fryer.ui.dashboard import dashboard_reads
from fryer.ui.published import Outcome
from fryer.ui.regions import GREAT_BRITAIN
from fryer.ui.snapshot import newest_snapshot, published
from tests.run.test_discovery import COLLISIONS, POSTCODES
from tests.ui.collisions_space import HAPPENED, collisions_space
from tests.ui.dashboard_space import without_objects
from tests.ui.space import Page, chart_specs, page_text, read, sample_space
from tests.ui.test_collisions import (
    BY_REGION as REGIONS_COUNTED,
)
from tests.ui.test_collisions import (
    FIRST_READ,
    REVISED,
    aggregate_of,
)
from tests.ui.test_dashboard import Address

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from fryer.core.ids import ContentHash

# The newest year of the examples' collisions, which the page sums up first
NEWEST = max(HAPPENED)
NIGHT = NIGHT_AGAINST_DAY


@pytest.fixture(scope="module")
def space(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return collisions_space(folder=tmp_path_factory.mktemp("collisions"))


def _numbers(*, share_before: float | None) -> YearInNumbers:
    return YearInNumbers(
        year=2024,
        collisions=1_000,
        casualties=1_300,
        fatal=15,
        recorded=240,
        adjusted=250.4,
        share_before=share_before,
    )


def _night(*, like_for_like: float | None) -> Ratios:
    return Ratios(
        comparison=NIGHT,
        exposed_share=0.035,
        unexposed_share=0.0125,
        all_roads=2.8,
        like_for_like=like_for_like,
    )


def _drawn(*, roads_read: Collisions | None, asked: Address) -> mo.Html:
    return collisions_page(
        collisions=roads_read,
        region=region_picker(collisions=roads_read, params=asked),
        year=year_picker(collisions=roads_read, params=asked),
    )


def test_a_space_without_the_aggregates_has_no_collisions(tmp_path: Path) -> None:
    # The sample export publishes neither aggregate
    roads = collisions(root=sample_space(folder=tmp_path), datasets=DATASETS)

    page = read(drawn=collisions_page(collisions=roads, region=None, year=None))

    assert roads is None
    assert f"No road collisions are published yet: they need {BY_CIRCUMSTANCE}" in page


def test_a_space_no_run_has_published_has_no_collisions(tmp_path: Path) -> None:
    assert collisions(root=tmp_path, datasets=DATASETS) is None
    assert region_picker(collisions=None, params=Address()) is None
    assert year_picker(collisions=None, params=Address()) is None


def test_the_regions_and_years_are_picked_from_what_is_published(
    space: Path,
) -> None:
    roads = collisions(root=space, datasets=DATASETS)

    region = region_picker(collisions=roads, params=Address())
    year = year_picker(collisions=roads, params=Address())

    assert region is not None
    assert year is not None
    # The directory example's English postcodes are in a synthetic region
    assert region.options == {
        "Great Britain": "K03000001",
        "E12999001": "E12999001",
        "Scotland": "S92000003",
        "Wales": "W92000004",
    }
    assert list(year.options) == sorted(HAPPENED, reverse=True)
    assert (region.value, year.value) == ("K03000001", NEWEST)


def test_the_page_sums_up_the_year_picked_from_the_aggregates(space: Path) -> None:
    roads = collisions(root=space, datasets=DATASETS)
    asked = Address(region="W92000004", year="2024")
    region = region_picker(collisions=roads, params=asked)
    year = year_picker(collisions=roads, params=asked)

    page = read(drawn=collisions_page(collisions=roads, region=region, year=year))

    assert roads is not None
    assert "Wales in 2024" in page
    assert "collisions in which someone was hurt" in page
    assert f"<code>{BY_REGION}</code>: 2 keys, 2024 to 2025" in page
    assert f"<code>{REGIONS}</code>: 2 keys, BSC to BUC" in page
    # The map's own spec, and its numbers below it
    assert "Fatal or serious share by region in 2024" in page
    assert "Fatal share by speed limit and light" in page
    assert "Dark with no lighting against dark with lights lit" in page
    assert "Checked against published work" in page
    assert page.count(f"<td>{Outcome.NOT_PUBLISHED}</td>") == len(roads.compared)
    assert "Contains Department for Transport data" in page


@pytest.mark.parametrize(
    ("share_before", "said"),
    [
        (None, "25.0% of them all; as"),
        (0.2, "25.0% of them all, against 20.0% in 2023;"),
    ],
)
def test_a_year_s_adjusted_share_is_set_against_the_year_before(
    share_before: float | None, said: str
) -> None:
    text = year_text(
        numbers=_numbers(share_before=share_before),
        named="London",
        year=2024,
        left_out="",
    )

    assert "## London in 2024" in text
    assert "1,000 collisions in which someone was hurt" in text
    # A count of collisions, not of the people they killed
    assert "1,300 casualties, and 15 of the collisions fatal." in text
    assert "of them were fatal" not in text
    assert "250 were fatal or serious" in text
    assert said in text
    assert "as the police recorded them, 240." in text
    assert "no region" not in text


def test_collisions_placed_in_no_region_are_said_to_be_left_out() -> None:
    text = year_text(
        numbers=_numbers(share_before=None),
        named="Great Britain",
        year=2024,
        left_out=lost_text(unplaced=4),
    )

    assert text.endswith(
        "4 more were reported in a district and LSOA the newest postcode"
        " directory places in no region, and are counted only in the"
        " circumstances below."
    )


def test_a_year_without_collisions_in_the_region_says_so() -> None:
    text = year_text(numbers=None, named="Scotland", year=2024, left_out="")

    assert text == "## Scotland in 2024\n\nNo collision of 2024 is published here."


def test_the_reporting_change_is_said_at_either_end_of_the_years() -> None:
    shares = pl.DataFrame(
        {
            "year": [2021, 2021, 2023, 2023],
            "series": ["Adjusted", "As recorded"] * 2,
            "share": [0.24, 0.225, 0.268, 0.262],
        }
    )

    text = reporting_text(shares=shares, named="Wales")

    assert text == (
        " Of Wales's collisions, the share fatal or serious was 22.5% as"
        " recorded and 24.0% adjusted in 2021 and 26.2% as recorded and 26.8%"
        " adjusted in 2023."
    )


@pytest.mark.parametrize(
    ("years", "said"), [((2024,), "2024"), ((2021, 2025), "2021 to 2025")]
)
def test_the_years_counted_together_are_said_by_their_ends(
    years: tuple[int, ...], said: str
) -> None:
    assert years_text(years=years) == said


def test_the_night_is_compared_with_the_day_on_all_roads_and_like_for_like() -> None:
    text = circumstances_text(night=_night(like_for_like=2.81), years="2021 to 2025")

    assert "the years 2021 to 2025 are counted together" in text
    # A ratio of the two fatal shares, not of the collisions counted
    assert text.endswith(
        "At night, between midnight and 5am, 3.5% of collisions were fatal,"
        " against 1.2% between 7am and 7pm: a collision at night was 2.8 times"
        " as likely to be fatal as one by day, and 2.8 times as likely on roads"
        " of the same speed limit and area."
    )
    assert "as many" not in text


def test_a_night_no_deadlier_on_like_roads_is_said_as_it_is() -> None:
    # The text is worked out from the data, which need not keep the ratio
    # above one
    text = circumstances_text(night=_night(like_for_like=0.84), years="2024")

    assert "and 0.8 times as likely on roads of the same speed limit" in text
    assert "still" not in text


def test_the_night_s_hours_and_roads_are_said_as_the_comparison_makes_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(figures, "NIGHT", figures.Hours(first=1, last=3))
    monkeypatch.setattr(figures, "DAY", figures.Hours(first=9, last=16))
    night = replace(
        _night(like_for_like=2.0),
        comparison=replace(NIGHT, held_text="the same speed limit"),
    )

    text = circumstances_text(night=night, years="2024")

    assert "At night, between 1am and 4am, 3.5%" in text
    assert "against 1.2% between 9am and 5pm:" in text
    assert text.endswith("as likely on roads of the same speed limit.")


def test_a_night_with_no_ratio_is_not_compared() -> None:
    text = circumstances_text(night=_night(like_for_like=None), years="2024")

    assert "At night" not in text


def test_a_ratio_not_measured_is_shown_as_a_dash() -> None:
    table = read(drawn=mo.Html(ratios_table(contrasts=[_night(like_for_like=None)])))

    assert "<td>2.8 times</td><td>—</td>" in table
    assert f"<td>{NIGHT.held_text}</td>" in table
    # On all roads against on like roads, as "as recorded" is said of the
    # severity the police record
    assert "<th>Ratio on all roads</th><th>Ratio on like roads</th>" in table
    assert "as recorded" not in table.lower()


def test_the_dashboard_runs_as_marimo_runs_it(
    space: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = page_text(page=Page.COLLISIONS, root=space, monkeypatch=monkeypatch)

    assert TITLE.removeprefix("# ") in text
    assert f"Great Britain in {NEWEST}" in text


def test_a_snapshot_without_the_outlines_draws_no_map(space: Path) -> None:
    roads = collisions(root=space, datasets=DATASETS)
    assert roads is not None
    unoutlined = replace(roads, outlines=None, areas=None)
    asked = Address()

    page = read(
        drawn=collisions_page(
            collisions=unoutlined,
            region=region_picker(collisions=unoutlined, params=asked),
            year=year_picker(collisions=unoutlined, params=asked),
        )
    )

    assert f"the snapshot holds no {REGIONS} {OUTLINES} to outline them" in page


def test_the_page_reads_the_aggregates_and_never_the_collisions_they_count(
    space: Path, tmp_path: Path
) -> None:
    # The space again, without the objects of what the page does not show,
    # the collisions and the directory among them, so a read of any would
    # fail
    root = without_objects(
        space=space, kept=(*AGGREGATES, REGIONS), to=tmp_path / "space"
    )
    found = exported(root=root)
    snapshot = newest_snapshot(exported=found)
    assert snapshot is not None
    for base in (COLLISIONS, POSTCODES):
        with pytest.raises(StoreError):
            published(root=root, exported=found, snapshot=snapshot, asset=base)

    page = read(
        drawn=_drawn(
            roads_read=collisions(root=root, datasets=DATASETS), asked=Address()
        )
    )

    assert f"Great Britain in {NEWEST}" in page
    assert f"Fatal or serious share by region in {NEWEST}" in page
    assert "Fatal share by hour of the day" in page


def test_the_adjusted_share_keeps_its_colour_across_the_charts_over_time(
    space: Path,
) -> None:
    specs = chart_specs(
        drawn=_drawn(
            roads_read=collisions(root=space, datasets=DATASETS), asked=Address()
        )
    )

    def colours(*, title: str) -> dict[str, str]:
        # Of the lines, the first layer of a chart drawn in layers
        lines = specs[title].get("layer", [specs[title]])[0]
        scale = lines["encoding"]["color"]["scale"]
        return dict(zip(scale["domain"], scale["range"], strict=True))

    each_month = colours(title="Collisions each month")
    each_year = colours(title="Fatal or serious share each year")
    # The fatal or serious as DfT adjusts them, in the first colour in both
    assert each_month[figures.FATAL_OR_SERIOUS] == each_year[figures.ADJUSTED]
    assert each_year[figures.ADJUSTED] == CATEGORICAL[0]
    assert each_year[figures.RECORDED] != each_year[figures.ADJUSTED]


def test_the_monthly_table_rounds_adjusted_counts_as_the_tooltip_does(
    space: Path,
) -> None:
    # A month's adjusted counts are estimates, so seldom whole
    roads_read = collisions(root=space, datasets=DATASETS)
    assert roads_read is not None
    counted = figures.monthly(
        by_region=roads_read.by_region.frame, region=GREAT_BRITAIN
    )
    fractional = counted.filter(pl.col("collisions") % 1 != 0)
    assert not fractional.is_empty()

    page = read(drawn=_drawn(roads_read=roads_read, asked=Address()))

    for each in fractional.iter_rows(named=True):
        assert f"<td>{round(each['collisions']):,}</td>" in page


# 16 collisions of 2024 the circumstances count, and 14 the regions place
CIRCUMSTANCES_COUNTED = pl.LazyFrame({"year": [2024, 2024], "collisions": [9, 7]})


# What the year text says of the collisions placed in no region, by whether
# the two keys of the year count alike
COUNTED = (
    "2 more were reported in a district and LSOA the newest postcode directory"
    " places in no region"
)
UNPUBLISHED = (
    f"Key 2024 of <code>{BY_CIRCUMSTANCE}</code> is not published here, as a"
    " check may hold it, so nothing of it is shown."
)
APART = (
    f"Key 2024 of <code>{BY_CIRCUMSTANCE}</code> and of <code>{BY_REGION}</code>"
    " were built from different versions of <code>dft.road_collisions</code>"
)


@pytest.mark.parametrize(
    ("circumstances", "regions", "said"),
    [
        # Both keys of the year built from one version of its collisions
        ({"2024": FIRST_READ}, {"2024": FIRST_READ}, COUNTED),
        # A check holds the circumstances' key, so none of its collisions are
        # counted, and one less the other would be negative
        ({}, {"2024": FIRST_READ}, UNPUBLISHED),
        # A check holds the newest version of one, built from a revision
        ({"2024": FIRST_READ}, {"2024": REVISED}, APART),
    ],
)
def test_the_collisions_in_no_region_are_counted_only_from_keys_alike(
    circumstances: Mapping[str, ContentHash],
    regions: Mapping[str, ContentHash],
    said: str,
) -> None:
    text = unplaced_text(
        by_circumstance=aggregate_of(
            asset=BY_CIRCUMSTANCE,
            frame=CIRCUMSTANCES_COUNTED.filter(pl.lit(value=bool(circumstances))),
            read=circumstances,
        ),
        by_region=aggregate_of(asset=BY_REGION, frame=REGIONS_COUNTED, read=regions),
        year=2024,
    )

    # As a person reads it, and never a count below nothing
    assert said in html.unescape(text)
    assert "-" not in html.unescape(text)


def test_a_year_whose_circumstances_a_check_holds_says_so_not_a_count(
    space: Path,
) -> None:
    # The newest key of the circumstances held, its rows with it
    roads_read = collisions(root=space, datasets=DATASETS)
    assert roads_read is not None
    circumstances = roads_read.by_circumstance
    held = replace(
        roads_read,
        by_circumstance=replace(
            circumstances,
            keys={
                key: each for key, each in circumstances.keys.items() if key != NEWEST
            },
            frame=circumstances.frame.filter(pl.col("year") != int(NEWEST)),
        ),
    )

    page = read(drawn=_drawn(roads_read=held, asked=Address()))

    assert f"Great Britain in {NEWEST}" in page
    assert (
        f"Key {NEWEST} of <code>{BY_CIRCUMSTANCE}</code> is not published here" in page
    )
    assert "more were reported in a district and LSOA" not in page


def test_a_page_without_a_map_reads_no_outlines(space: Path) -> None:
    # As a dashboard that draws no map, which neither reads the outlines nor
    # gives their licence, though the snapshot holds them
    mapped, unmapped = (
        dashboard_reads(
            root=space, datasets=DATASETS, aggregates=AGGREGATES, mapped=each
        )
        for each in (True, False)
    )

    assert mapped is not None
    assert unmapped is not None
    assert mapped.outlines is not None
    assert (unmapped.outlines, unmapped.areas) == (None, None)
    assert [each.name for each in mapped.declarations] == [*AGGREGATES, REGIONS]
    assert [each.name for each in unmapped.declarations] == list(AGGREGATES)
    # Each aggregate by its name, whatever order it was asked in
    assert {name: each.asset for name, each in unmapped.aggregates.items()} == dict(
        zip(AGGREGATES, AGGREGATES, strict=True)
    )

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import pytest

from fryer.core.clock import FrozenClock
from fryer.core.graph import load_graph
from fryer.core.keys import ALL_KEY, ExpectedKey, KeysError, expected_keys
from tests.core.declarations import (
    ARTICLE_PAGES,
    DATASETS,
    DISCOVERED,
    FEED_ITEMS,
    MINIMAL,
    MONTHLY,
    derived,
    listed,
    newest,
    ranged,
    write_declaration,
    yearly,
)

if TYPE_CHECKING:
    from pathlib import Path

    from fryer.core.graph import Graph

LAND_REGISTRY = "land_registry.price_paid"
WINTER = datetime(2026, 12, 15, 9, 0, tzinfo=UTC)
# December 2010 to June 2026, six months behind December 2026
CRIME_MONTHS = 187
STATIC = 'kind = "static"\nvalues = ["2021", "2011"]'
# The repo's datasets that discover their keys, offering none, so the keys
# listed are the ranges alone
NONE_OFFERED = {
    "raw.dft.road_collisions": frozenset[str](),
    "raw.ons.postcode_directory": frozenset[str](),
    "raw.nhs_england.ae_attendances_and_emergency_admissions": frozenset[str](),
    "raw.nhs_england.cancelled_elective_operations": frozenset[str](),
    "raw.nhs_england.community_diagnostic_centre_activity": frozenset[str](),
    "raw.nhs_england.community_health_services_waiting_lists": frozenset[str](),
    "raw.nhs_england.diagnostic_imaging_by_provider": frozenset[str](),
    "raw.nhs_england.mixed_sex_accommodation_breaches_by_site": frozenset[str](),
    "raw.nhs_england.rtt_admitted_pathways": frozenset[str](),
    "raw.nhs_england.rtt_incomplete_pathways": frozenset[str](),
    "raw.nhs_england.rtt_new_periods": frozenset[str](),
    "raw.nhs_england.rtt_non_admitted_pathways": frozenset[str](),
    "raw.nhs_england.virtual_wards_by_icb": frozenset[str](),
    "raw.nhs_england.virtual_wards_by_provider": frozenset[str](),
    "raw.nhs_england.vte_risk_assessment": frozenset[str](),
    "raw.nhs_england.vte_risk_assessment_before_2011": frozenset[str](),
    "raw.nhs_england.vte_risk_assessment_before_2012": frozenset[str](),
    "raw.nhs_england.vte_risk_assessment_before_2015": frozenset[str](),
    "raw.nhs_england.vte_risk_assessment_before_2017": frozenset[str](),
    "raw.nhs_england.vte_risk_assessment_before_2020": frozenset[str](),
}


def _graph(*, directory: Path, texts: dict[str, str]) -> Graph:
    for name, text in texts.items():
        write_declaration(directory=directory, name=name, text=text)
    return load_graph(directory=directory)


def _keys(
    *,
    graph: Graph,
    at: datetime,
    asset: str,
    discovered: dict[str, frozenset[str]],
) -> list[str]:
    listing = expected_keys(
        graph=graph, clock=FrozenClock(at=at), discovered=discovered
    )
    return [each.key for each in listing[asset]]


def _years(*, first: int, last: int) -> list[str]:
    return [str(year) for year in range(first, last + 1)]


def test_land_registry_is_listed_from_1995_to_this_year() -> None:
    graph = load_graph(directory=DATASETS)

    listing = expected_keys(
        graph=graph, clock=FrozenClock(at=WINTER), discovered=NONE_OFFERED
    )

    raw = f"raw.{LAND_REGISTRY}"
    assert [each.key for each in listing[raw]] == _years(first=1995, last=2026)
    assert [each.key for each in listing[LAND_REGISTRY]] == _years(
        first=1995, last=2026
    )
    assert listing[raw][-1] == ExpectedKey(key="2026", reads={})
    assert listing[LAND_REGISTRY][-1] == ExpectedKey(key="2026", reads={raw: ("2026",)})


def test_a_monthly_dataset_is_listed_six_months_late(tmp_path: Path) -> None:
    graph = _graph(directory=tmp_path, texts={"example.crimes": MONTHLY})

    keys = _keys(graph=graph, at=WINTER, asset="example.crimes", discovered={})

    assert len(keys) == CRIME_MONTHS
    assert (keys[0], keys[1], keys[-1]) == ("2010-12", "2011-01", "2026-06")


@pytest.mark.parametrize(
    ("at", "newest"),
    [
        (datetime(2026, 6, 30, 23, 30, tzinfo=UTC), "2025-12"),
        (datetime(2026, 7, 1, 0, 0, tzinfo=UTC), "2026-01"),
    ],
)
def test_the_lag_moves_at_midnight_utc(
    tmp_path: Path, at: datetime, newest: str
) -> None:
    graph = _graph(directory=tmp_path, texts={"example.crimes": MONTHLY})

    assert (
        _keys(graph=graph, at=at, asset="example.crimes", discovered={})[-1] == newest
    )


def test_this_year_becomes_a_key_on_new_year() -> None:
    graph = load_graph(directory=DATASETS)
    clock = FrozenClock(at=datetime(2026, 12, 31, 23, 59, 59, tzinfo=UTC))

    before = expected_keys(graph=graph, clock=clock, discovered=NONE_OFFERED)
    clock.advance(by=timedelta(seconds=1))
    after = expected_keys(graph=graph, clock=clock, discovered=NONE_OFFERED)

    assert before[LAND_REGISTRY][-1].key == "2026"
    assert after[LAND_REGISTRY][-1].key == "2027"


@dataclass(frozen=True, kw_only=True)
class _Range:
    step: str
    start: str
    lag: int
    at: datetime
    expected: list[str]


RANGES = {
    "quarter end": _Range(
        step="quarter",
        start="2025-Q4",
        lag=0,
        at=datetime(2026, 3, 31, tzinfo=UTC),
        expected=["2025-Q4", "2026-Q1"],
    ),
    "a new quarter": _Range(
        step="quarter",
        start="2025-Q4",
        lag=0,
        at=datetime(2026, 4, 1, tzinfo=UTC),
        expected=["2025-Q4", "2026-Q1", "2026-Q2"],
    ),
    "a quarter late, over new year": _Range(
        step="quarter",
        start="2026-Q3",
        lag=1,
        at=datetime(2027, 2, 15, tzinfo=UTC),
        expected=["2026-Q3", "2026-Q4"],
    ),
    "a month late, over new year": _Range(
        step="month",
        start="2026-11",
        lag=1,
        at=datetime(2027, 1, 15, tzinfo=UTC),
        expected=["2026-11", "2026-12"],
    ),
    "a leap day": _Range(
        step="day",
        start="2024-02-28",
        lag=0,
        at=datetime(2024, 3, 1, tzinfo=UTC),
        expected=["2024-02-28", "2024-02-29", "2024-03-01"],
    ),
    "no leap day": _Range(
        step="day",
        start="2023-02-28",
        lag=0,
        at=datetime(2023, 3, 1, tzinfo=UTC),
        expected=["2023-02-28", "2023-03-01"],
    ),
    "a day late onto a leap day": _Range(
        step="day",
        start="2028-02-28",
        lag=1,
        at=datetime(2028, 3, 1, tzinfo=UTC),
        expected=["2028-02-28", "2028-02-29"],
    ),
    "start this year": _Range(
        step="year", start="2026", lag=0, at=WINTER, expected=["2026"]
    ),
    "start next year": _Range(step="year", start="2027", lag=0, at=WINTER, expected=[]),
    "a lag past the start": _Range(
        step="year", start="2025", lag=2, at=WINTER, expected=[]
    ),
}


@pytest.mark.parametrize("case", list(RANGES.values()), ids=list(RANGES))
def test_a_range_is_listed_at_its_boundaries(tmp_path: Path, case: _Range) -> None:
    text = ranged(
        name="example.series", step=case.step, start=case.start, lag_steps=case.lag
    )
    graph = _graph(directory=tmp_path, texts={"example.series": text})

    assert (
        _keys(graph=graph, at=case.at, asset="example.series", discovered={})
        == case.expected
    )


def test_static_keys_are_listed_in_order(tmp_path: Path) -> None:
    text = listed(name="example.areas", keys=STATIC)
    graph = _graph(directory=tmp_path, texts={"example.areas": text})

    assert _keys(graph=graph, at=WINTER, asset="example.areas", discovered={}) == [
        "2011",
        "2021",
    ]


def test_discovered_keys_are_what_the_source_offers(tmp_path: Path) -> None:
    text = listed(name="example.releases", keys=DISCOVERED)
    graph = _graph(directory=tmp_path, texts={"example.releases": text})
    offer = {"raw.example.releases": frozenset({"2025-05", "2024-11"})}

    keys = _keys(graph=graph, at=WINTER, asset="example.releases", discovered=offer)

    assert keys == ["2024-11", "2025-05"]


def test_a_series_whose_newest_file_is_listed_has_the_one_key_all(
    tmp_path: Path,
) -> None:
    # Declared, not discovered, so expected without an offer
    graph = _graph(
        directory=tmp_path, texts={"example.series": newest(name="example.series")}
    )

    assert _keys(graph=graph, at=WINTER, asset="example.series", discovered={}) == [
        ALL_KEY
    ]
    assert (
        "discovered keys were given for assets that do not discover their keys:"
        " raw.example.series"
    ) in _refusal(graph=graph, discovered={"raw.example.series": frozenset({"x"})})


def test_same_keeps_each_key(tmp_path: Path) -> None:
    graph = _graph(
        directory=tmp_path,
        texts={
            "example.sales": MINIMAL,
            "derived.clean": derived(
                name="derived.clean", reads={"example.sales": "same"}
            ),
        },
    )

    listing = expected_keys(graph=graph, clock=FrozenClock(at=WINTER), discovered={})

    assert listing["derived.clean"][0] == ExpectedKey(
        key="2020", reads={"example.sales": ("2020",)}
    )
    assert [each.key for each in listing["derived.clean"]] == _years(
        first=2020, last=2026
    )


def test_two_same_reads_give_the_keys_both_have(tmp_path: Path) -> None:
    graph = _graph(
        directory=tmp_path,
        texts={
            "example.sales": yearly(name="example.sales", start="1995"),
            "example.rents": yearly(name="example.rents", start="2001"),
            "derived.both": derived(
                name="derived.both",
                reads={"example.sales": "same", "example.rents": "same"},
            ),
        },
    )

    assert _keys(graph=graph, at=WINTER, asset="derived.both", discovered={}) == _years(
        first=2001, last=2026
    )


def test_rollup_makes_a_year_from_its_months(tmp_path: Path) -> None:
    graph = _graph(
        directory=tmp_path,
        texts={
            "example.crimes": MONTHLY,
            "derived.yearly": derived(
                name="derived.yearly", reads={"example.crimes": "rollup"}
            ),
        },
    )

    listing = {
        each.key: each.reads["example.crimes"]
        for each in expected_keys(
            graph=graph, clock=FrozenClock(at=WINTER), discovered={}
        )["derived.yearly"]
    }

    assert list(listing) == _years(first=2010, last=2026)
    assert listing["2010"] == ("2010-12",)
    assert listing["2011"] == tuple(f"2011-{month:02d}" for month in range(1, 13))
    assert listing["2026"] == tuple(f"2026-{month:02d}" for month in range(1, 7))


@pytest.mark.parametrize(
    ("step", "start", "expected"),
    [
        ("quarter", "2025-Q3", ("2025-Q3", "2025-Q4")),
        ("day", "2024-12-30", ("2024-12-30", "2024-12-31")),
    ],
)
def test_rollup_starts_from_quarters_and_days(
    tmp_path: Path, step: str, start: str, expected: tuple[str, ...]
) -> None:
    graph = _graph(
        directory=tmp_path,
        texts={
            "example.series": ranged(
                name="example.series", step=step, start=start, lag_steps=0
            ),
            "derived.yearly": derived(
                name="derived.yearly", reads={"example.series": "rollup"}
            ),
        },
    )

    first = expected_keys(graph=graph, clock=FrozenClock(at=WINTER), discovered={})[
        "derived.yearly"
    ][0]

    assert first == ExpectedKey(key=start[:4], reads={"example.series": expected})


def test_same_and_rollup_meet_on_years(tmp_path: Path) -> None:
    graph = _graph(
        directory=tmp_path,
        texts={
            "example.sales": yearly(name="example.sales", start="1995"),
            "example.crimes": MONTHLY,
            "derived.joined": derived(
                name="derived.joined",
                reads={"example.sales": "same", "example.crimes": "rollup"},
            ),
        },
    )

    first = expected_keys(graph=graph, clock=FrozenClock(at=WINTER), discovered={})[
        "derived.joined"
    ][0]

    assert first.key == "2010"
    assert first.reads == {"example.crimes": ("2010-12",), "example.sales": ("2010",)}


def test_all_makes_one_key_from_every_key(tmp_path: Path) -> None:
    graph = _graph(
        directory=tmp_path,
        texts={
            "example.sales": yearly(name="example.sales", start="2024"),
            "example.rents": yearly(name="example.rents", start="2025"),
            "derived.summary": derived(
                name="derived.summary",
                reads={"example.sales": "all", "example.rents": "all"},
            ),
        },
    )

    listing = expected_keys(graph=graph, clock=FrozenClock(at=WINTER), discovered={})

    assert listing["derived.summary"] == (
        ExpectedKey(
            key=ALL_KEY,
            reads={
                "example.rents": ("2025", "2026"),
                "example.sales": ("2024", "2025", "2026"),
            },
        ),
    )


def test_latest_joins_the_newest_key_to_every_key(tmp_path: Path) -> None:
    releases = listed(name="example.areas", keys=DISCOVERED)
    graph = _graph(
        directory=tmp_path,
        texts={
            "example.sales": yearly(name="example.sales", start="2025"),
            "example.areas": releases,
            "derived.by_area": derived(
                name="derived.by_area",
                reads={"example.sales": "same", "example.areas": "latest"},
            ),
        },
    )
    offer = {"raw.example.areas": frozenset({"2024-11", "2025-05"})}

    listing = expected_keys(graph=graph, clock=FrozenClock(at=WINTER), discovered=offer)

    assert listing["derived.by_area"] == tuple(
        ExpectedKey(
            key=year,
            reads={"example.areas": ("2025-05",), "example.sales": (year,)},
        )
        for year in ("2025", "2026")
    )


def test_all_with_latest_reads_the_newest_key(tmp_path: Path) -> None:
    boundaries = listed(name="example.areas", keys=STATIC)
    graph = _graph(
        directory=tmp_path,
        texts={
            "example.sales": yearly(name="example.sales", start="2026"),
            "example.areas": boundaries,
            "derived.summary": derived(
                name="derived.summary",
                reads={"example.sales": "all", "example.areas": "latest"},
            ),
        },
    )

    assert expected_keys(graph=graph, clock=FrozenClock(at=WINTER), discovered={})[
        "derived.summary"
    ] == (
        ExpectedKey(
            key=ALL_KEY,
            reads={"example.areas": ("2021",), "example.sales": ("2026",)},
        ),
    )


@pytest.mark.parametrize("mapping", ["same", "rollup", "all"])
def test_an_input_with_no_keys_yet_gives_no_keys(tmp_path: Path, mapping: str) -> None:
    graph = _graph(
        directory=tmp_path,
        texts={
            "example.crimes": ranged(
                name="example.crimes", step="month", start="2030-01", lag_steps=0
            ),
            "derived.later": derived(
                name="derived.later", reads={"example.crimes": mapping}
            ),
        },
    )

    assert _keys(graph=graph, at=WINTER, asset="derived.later", discovered={}) == []


def test_latest_of_an_empty_offer_gives_no_keys(tmp_path: Path) -> None:
    graph = _graph(
        directory=tmp_path,
        texts={
            "example.sales": MINIMAL,
            "example.areas": listed(name="example.areas", keys=DISCOVERED),
            "derived.by_area": derived(
                name="derived.by_area",
                reads={"example.sales": "same", "example.areas": "latest"},
            ),
        },
    )
    offer = {"raw.example.areas": frozenset[str]()}

    assert (
        _keys(graph=graph, at=WINTER, asset="derived.by_area", discovered=offer) == []
    )


def test_a_rollup_feeds_a_same_downstream(tmp_path: Path) -> None:
    graph = _graph(
        directory=tmp_path,
        texts={
            "example.crimes": MONTHLY,
            "derived.yearly": derived(
                name="derived.yearly", reads={"example.crimes": "rollup"}
            ),
            "derived.report": derived(
                name="derived.report", reads={"derived.yearly": "same"}
            ),
        },
    )

    listing = expected_keys(graph=graph, clock=FrozenClock(at=WINTER), discovered={})

    assert list(listing) == list(graph.inputs)
    assert listing["derived.report"][0] == ExpectedKey(
        key="2010", reads={"derived.yearly": ("2010",)}
    )


def _refusal(*, graph: Graph, discovered: dict[str, frozenset[str]]) -> str:
    with pytest.raises(KeysError) as raised:
        expected_keys(graph=graph, clock=FrozenClock(at=WINTER), discovered=discovered)
    return str(raised.value)


def test_a_discovered_source_needs_its_offer(tmp_path: Path) -> None:
    graph = _graph(
        directory=tmp_path,
        texts={"example.releases": listed(name="example.releases", keys=DISCOVERED)},
    )

    assert (
        "raw.example.releases discovers its keys, but no discovered keys were given"
        in _refusal(graph=graph, discovered={})
    )


@pytest.mark.parametrize(
    "asset", ["raw.example.sales", "example.sales", "raw.nothing.here"]
)
def test_an_offer_for_a_source_that_does_not_discover_is_refused(
    tmp_path: Path, asset: str
) -> None:
    graph = _graph(directory=tmp_path, texts={"example.sales": MINIMAL})

    problems = _refusal(graph=graph, discovered={asset: frozenset({"2024"})})

    assert (
        "discovered keys were given for assets that do not discover their keys:"
        f" {asset}"
    ) in problems


def test_collected_keys_wait_for_step_15_1(tmp_path: Path) -> None:
    graph = _graph(directory=tmp_path, texts={"news.feed_items": FEED_ITEMS})

    assert "raw.news.feed_items collects its keys, which are listed from step 15.1" in (
        _refusal(graph=graph, discovered={})
    )


def test_dependent_fetches_wait_for_step_15_3(tmp_path: Path) -> None:
    graph = _graph(
        directory=tmp_path,
        texts={
            "example.sales": MINIMAL,
            "news.article_pages": ARTICLE_PAGES.replace(
                '"news.feed_items" = "same"', '"example.sales" = "same"', 1
            ),
        },
    )

    assert (
        "raw.news.article_pages is a dependent fetch, whose keys are listed from"
        " step 15.3"
    ) in _refusal(graph=graph, discovered={})

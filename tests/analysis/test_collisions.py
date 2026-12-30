import polars as pl

from fryer.analysis.collisions import (
    SEVERITIES,
    UNLOCATED,
    by_district,
    unlocated_by_year,
    unlocated_chart,
)

# Synthetic collisions: of 2024's slight ones, one has no location at all, one
# a district alone and one a grid position alone
COLLISIONS = pl.LazyFrame(
    {
        "collision_year": [2024, 2024, 2024, 2024, 2025],
        "collision_severity": ["slight", "slight", "slight", "fatal", "serious"],
        "latitude": [None, None, 51.5, 52.0, 53.0],
        "longitude": [None, None, -0.1, -1.0, -2.0],
        "local_authority_ons_district": [
            None,
            "E06999001",
            None,
            "E06999001",
            "E06999002",
        ],
        "number_of_casualties": [1, 2, 1, 3, 1],
        "number_of_vehicles": [2, 1, 1, 2, 4],
    }
)


def test_a_collision_with_neither_position_nor_district_is_unlocated() -> None:
    assert unlocated_by_year(collisions=COLLISIONS).to_dicts() == [
        {
            "year": 2024,
            "series": "fatal",
            "collisions": 1,
            "unlocated": 0,
            "share": 0.0,
        },
        {
            "year": 2024,
            "series": "slight",
            "collisions": 3,
            "unlocated": 1,
            "share": 1 / 3,
        },
        {
            "year": 2025,
            "series": "serious",
            "collisions": 1,
            "unlocated": 0,
            "share": 0.0,
        },
    ]


def test_the_unlocated_are_drawn_by_severity_in_its_order() -> None:
    spec = unlocated_chart(unlocated=unlocated_by_year(collisions=COLLISIONS))

    encoding = spec.to_dict()["encoding"]
    assert encoding["color"]["scale"]["domain"] == list(SEVERITIES)
    assert encoding["y"]["title"] == UNLOCATED.title


def test_each_district_counts_its_collisions_most_first() -> None:
    assert by_district(collisions=COLLISIONS).to_dicts() == [
        {"district": "E06999001", "collisions": 2, "casualties": 5, "vehicles": 3},
        {"district": "E06999002", "collisions": 1, "casualties": 1, "vehicles": 4},
    ]

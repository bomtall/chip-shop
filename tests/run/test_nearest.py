from fryer.run.nearest import nearest_first

ORDER = ("2020", "2021", "2022", "2023", "2024")


def test_keys_come_nearest_first_and_the_newer_on_a_tie() -> None:
    assert nearest_first(order=ORDER, key="2022", among=ORDER) == [
        "2022",
        "2023",
        "2021",
        "2024",
        "2020",
    ]


def test_only_the_keys_asked_about_are_given() -> None:
    assert nearest_first(order=ORDER, key="2024", among=("2020", "2023")) == [
        "2023",
        "2020",
    ]

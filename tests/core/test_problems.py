from fryer.core.problems import listed


def test_problems_are_listed_one_to_a_line_under_their_heading() -> None:
    assert listed(heading="a.toml", problems=["name: missing", "keys: missing"]) == (
        "a.toml:\n  name: missing\n  keys: missing"
    )


def test_every_line_of_a_problem_spanning_several_is_indented() -> None:
    assert listed(heading="datasets", problems=["a cycle:\n  a\n  b"]) == (
        "datasets:\n  a cycle:\n    a\n    b"
    )

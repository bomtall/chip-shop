from fryer.cli.tables import SHORT_HASH, human
from fryer.run.output import RunOutput
from tests.run.sample_output import (
    SALES_2025_REBUILT,
    THIRD_RUN,
    held_postcodes,
    sample_plan,
    sample_run,
    sample_status,
)
from tests.store.sample_export import SALES_2024

THIRD = (
    "run sample-run-3: failed, started 2026-11-03T02:00:00Z, ended 2026-11-03T02:08:00Z"
)
REBUILT = SALES_2025_REBUILT[:SHORT_HASH]


def _lines(*, text: str) -> list[str]:
    # Cells apart, whatever the padding between them
    return [" ".join(line.split()) for line in text.splitlines()]


def test_a_plan_is_a_table_of_every_key() -> None:
    lines = _lines(text=human(output=sample_plan()))

    assert lines[:3] == [
        "planned at 2026-11-04T02:00:00Z",
        "asset key state estimated bytes reason",
        "raw.land_registry.price_paid 2026 failed 50,000,000 the last fetch failed",
    ]
    unavailable = (
        "raw.land_registry.price_paid 2027 unavailable the source does not offer it yet"
    )
    assert lines[3] == unavailable
    assert len(lines) == 2 + len(sample_plan().keys)


def test_columns_line_up() -> None:
    header, first = human(output=sample_plan()).splitlines()[1:3]

    assert header.index("key") == first.index("2026")
    assert header.index("reason") == first.index("the last fetch failed")
    assert not first.endswith(" ")


def test_a_run_says_what_happened_to_each_key() -> None:
    lines = _lines(text=human(output=sample_run()))

    assert lines == [
        THIRD,
        "asset key outcome detail",
        "raw.land_registry.price_paid 2026 failed HTTP 503 from data.example.org",
        f"land_registry.price_paid 2024 succeeded {SALES_2024[:SHORT_HASH]}",
        f"land_registry.price_paid 2025 held {REBUILT} held by row_count_bounds",
        "land_registry.price_paid 2026 skipped an input failed or was held",
    ]


def test_a_run_with_nothing_to_do_says_so() -> None:
    text = human(output=RunOutput(run=THIRD_RUN, results=()))

    assert text == f"{THIRD}\nnothing to do\n"


def test_a_run_not_ended_says_so() -> None:
    running = THIRD_RUN.model_copy(update={"ended_at": None})

    text = human(output=RunOutput(run=running, results=()))

    assert "started 2026-11-03T02:00:00Z, not ended\n" in text


def test_status_lists_the_last_run_the_holds_and_freshness() -> None:
    lines = _lines(text=human(output=sample_status()))

    assert lines == [
        "checked at 2026-11-04T02:00:00Z",
        THIRD,
        "",
        "held",
        "asset key content run failed checks",
        f"land_registry.price_paid 2025 {REBUILT} sample-run-3 row_count_bounds",
        "",
        "held assets",
        "asset run reason",
        f"ons.postcode_directory sample-run-3 {held_postcodes().reason}",
        "",
        "freshness",
        "asset newest key changed at",
        "land_registry.price_paid 2025 2026-11-02T02:05:00Z",
        "raw.land_registry.price_paid 2025 2026-11-01T02:10:00Z",
    ]


def test_a_check_of_one_column_names_it() -> None:
    status = sample_status()
    held = status.held[0]
    check = held.failed_checks[0].model_copy(update={"column_name": "price"})
    one = held.model_copy(update={"failed_checks": (check,)})

    text = human(output=status.model_copy(update={"held": (one,)}))

    assert "row_count_bounds on price" in text

from fryer.cli.tables import SHORT_HASH, human
from fryer.run.output import Expected, RunOutput
from tests.run.sample_output import (
    KILLED,
    PULL_REQUEST,
    SALES_2025_REBUILT,
    THIRD_RUN,
    held_postcodes,
    sample_against,
    sample_plan,
    sample_retain,
    sample_run,
    sample_status,
)
from tests.store.sample_export import GIT_SHA, SALES_2024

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


def test_a_cell_writes_control_characters_as_their_escapes() -> None:
    run = sample_run()
    failed = run.results[0].model_copy(
        update={"error": "could not parse 'x'\n\x1b[2J\x1b[31mfake line\u202e\u2028"}
    )
    text = human(output=run.model_copy(update={"results": (failed, *run.results[1:])}))

    lines = text.splitlines()
    assert len(lines) == 2 + len(run.results)
    assert lines[2].endswith(
        "could not parse 'x'\\n\\x1b[2J\\x1b[31mfake line\\u202e\\u2028"
    )
    assert "\x1b" not in text
    assert "\u202e" not in text
    assert "\u2028" not in text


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

    assert "row_count_bounds of price" in text


def test_a_plan_against_a_commit_lists_what_moves_and_counts_the_rest() -> None:
    lines = _lines(text=human(output=sample_against()))

    assert (
        lines[0] == f"{PULL_REQUEST[:SHORT_HASH]} against main ({GIT_SHA[:SHORT_HASH]})"
    )
    assert lines[1] == "asset expected proof rebuilds reason"
    assert lines[2].startswith(
        "land_registry.price_paid alias_or_hold keys:2 drawn_keys code changed;"
    )
    assert lines[3].startswith(
        "ons.postcode_directory promote full every_key config changed;"
    )
    assert lines[4:] == ["1 of 3 assets unchanged"]


def test_a_plan_against_says_when_it_may_miss_a_change() -> None:
    output = sample_against().model_copy(
        update={"dirty": True, "hashing_changed": True, "assets": ()}
    )

    lines = _lines(text=human(output=output))

    assert lines[0].endswith(
        ", with uncommitted changes against main (" + GIT_SHA[:SHORT_HASH] + ")"
    )
    assert "the code that works out data ids changed" in lines[1]
    # With nothing to list, no empty table
    assert lines[2:] == ["0 of 0 assets unchanged"]


def test_a_plan_against_lists_what_rebuilds_for_what_it_reads() -> None:
    sample = sample_against()
    reader = sample.assets[2].model_copy(
        update={"upstream": ("land_registry.price_paid",), "reason": "reads it"}
    )
    output = sample.model_copy(update={"assets": (*sample.assets[:2], reader)})

    lines = _lines(text=human(output=output))

    assert reader.expected == Expected.UNCHANGED
    assert lines[4] == f"{reader.asset} unchanged full nothing reads it"
    assert lines[5:] == ["0 of 3 assets unchanged"]


def test_retention_lists_each_snapshot_and_object_it_removed() -> None:
    lines = _lines(text=human(output=sample_retain()))

    assert lines == [
        (
            "retained at 2026-12-05T02:00:00Z, keeping what readers saw since"
            " 2026-11-05T02:00:00Z; pinned: none"
        ),
        "removed snapshots: 1, objects: 2, bytes: 2,100",
        "removed name bytes",
        "snapshot sample-run-1",
        f"object {SALES_2024[:SHORT_HASH]} 1,200",
        f"object {KILLED[:SHORT_HASH]} 900",
    ]


def test_a_dry_run_says_what_would_go_and_what_is_pinned() -> None:
    listed = sample_retain().model_copy(
        update={"dry_run": True, "pinned": (THIRD_RUN.run, "sample-run-4")}
    )

    lines = _lines(text=human(output=listed))

    assert lines[0].endswith(f"pinned: {THIRD_RUN.run}, sample-run-4")
    assert lines[1] == "would remove snapshots: 1, objects: 2, bytes: 2,100"

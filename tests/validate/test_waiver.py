from pathlib import Path

import pytest

from fryer.core.ids import ContentHash, RunId
from fryer.store.interface import KeyRef
from fryer.store.ledger_export import WaiverRow
from fryer.validate.validator import Check, ValidatorName
from fryer.validate.waiver import Waiver, WaiverError, load_waivers
from tests.core.declarations import DATASETS

# The repo's own waivers, which every run reads
WAIVERS = Path(__file__).parents[2] / "waivers.toml"

REF = KeyRef(asset="example.sales", key="2024")
CONTENT = ContentHash("a" * 64)
KURTOSIS = Check(
    validator=ValidatorName.KURTOSIS,
    column_name="price",
    passed=False,
    measured="96.0",
    expected="from 1.0 to 50.0",
)
WAIVER = Waiver(
    asset="example.sales",
    key="2024",
    content_hash=CONTENT,
    validator=ValidatorName.KURTOSIS,
    column_name="price",
    measured="96.0",
    reason="one sale of a large estate, checked against the source",
)
ENTRY = f"""\
[[waivers]]
asset = "example.sales"
key = "2024"
content_hash = "{CONTENT}"
validator = "kurtosis"
column_name = "price"
measured = "96.0"
reason = "one sale of a large estate, checked against the source"
"""


def test_the_committed_waivers_load_and_name_declared_assets() -> None:
    for waiver in load_waivers(path=WAIVERS):
        assert (DATASETS / f"{waiver.asset}.toml").is_file()


def test_an_entry_loads_as_a_waiver(tmp_path: Path) -> None:
    path = tmp_path / "waivers.toml"
    path.write_text(ENTRY, encoding="utf-8")

    assert load_waivers(path=path) == (WAIVER,)


def test_a_check_of_the_whole_table_leaves_its_column_out(tmp_path: Path) -> None:
    path = tmp_path / "waivers.toml"
    path.write_text(
        ENTRY.replace('validator = "kurtosis"', 'validator = "row_count_bounds"')
        .replace('column_name = "price"\n', "")
        .replace('measured = "96.0"', 'measured = "3"'),
        encoding="utf-8",
    )

    (waiver,) = load_waivers(path=path)

    assert waiver.column_name is None
    assert waiver.validator is ValidatorName.ROW_COUNT_BOUNDS


def test_waivers_of_one_check_of_other_content_load_together(tmp_path: Path) -> None:
    # A key rebuilt and held again for the same genuine anomaly is waived anew,
    # beside the waiver of the content it replaced
    rebuilt = ContentHash("b" * 64)
    path = tmp_path / "waivers.toml"
    path.write_text(ENTRY + ENTRY.replace(CONTENT, rebuilt), encoding="utf-8")

    assert load_waivers(path=path) == (
        WAIVER,
        WAIVER.model_copy(update={"content_hash": rebuilt}),
    )


def test_a_waiver_excuses_the_failed_check_it_names() -> None:
    assert WAIVER.excuses(ref=REF, content_hash=CONTENT, check=KURTOSIS)


@pytest.mark.parametrize(
    ("ref", "content", "check"),
    [
        pytest.param(
            REF,
            CONTENT,
            KURTOSIS.model_copy(update={"passed": True}),
            id="a check that passed",
        ),
        pytest.param(
            KeyRef(asset="example.other", key="2024"),
            CONTENT,
            KURTOSIS,
            id="another asset",
        ),
        pytest.param(
            KeyRef(asset="example.sales", key="2025"),
            CONTENT,
            KURTOSIS,
            id="another key",
        ),
        pytest.param(REF, ContentHash("b" * 64), KURTOSIS, id="rebuilt content"),
        pytest.param(
            REF,
            CONTENT,
            KURTOSIS.model_copy(update={"validator": ValidatorName.SKEW}),
            id="another validator",
        ),
        pytest.param(
            REF,
            CONTENT,
            KURTOSIS.model_copy(update={"column_name": "rooms"}),
            id="another column",
        ),
        pytest.param(
            REF,
            CONTENT,
            KURTOSIS.model_copy(update={"measured": "412.5"}),
            id="a later anomaly",
        ),
        pytest.param(
            REF,
            CONTENT,
            KURTOSIS.model_copy(update={"measured": None}),
            id="nothing measured",
        ),
    ],
)
def test_a_waiver_excuses_nothing_else(
    ref: KeyRef, content: ContentHash, check: Check
) -> None:
    assert not WAIVER.excuses(ref=ref, content_hash=content, check=check)


def test_a_waiver_applied_is_a_ledger_row() -> None:
    run = RunId("run-1")

    assert WAIVER.row(run=run) == WaiverRow(
        run=run,
        asset="example.sales",
        key="2024",
        content_hash=CONTENT,
        validator=ValidatorName.KURTOSIS,
        column_name="price",
        measured="96.0",
        reason="one sale of a large estate, checked against the source",
    )


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        pytest.param("waivers = [", "not readable as TOML", id="not TOML"),
        pytest.param(
            ENTRY.replace('content_hash = "' + "a" * 64, 'content_hash = "' + "A" * 64),
            "is not written in lower-case hex",
            id="hash not in lower-case hex",
        ),
        pytest.param(
            ENTRY.replace('reason = "one sale', 'reasons = "one sale'),
            "waivers.0.reason: Field required",
            id="no reason",
        ),
        pytest.param(
            ENTRY.replace(
                '"one sale of a large estate, checked against the source"', '""'
            ),
            "waivers.0.reason: String should have at least 1 character",
            id="empty reason",
        ),
        pytest.param(
            ENTRY.replace('measured = "96.0"\n', ""),
            "waivers.0.measured: Field required",
            id="nothing measured",
        ),
        pytest.param(
            ENTRY.replace('validator = "kurtosis"', 'validator = "kurtosys"'),
            "waivers.0.validator: Input should be",
            id="unknown validator",
        ),
        pytest.param(
            ENTRY.replace('validator = "kurtosis"', 'validator = "raw_size_change"'),
            "raw_size_change judges a raw download, which no waiver releases",
            id="raw validator",
        ),
        pytest.param(
            ENTRY + ENTRY.replace('measured = "96.0"', 'measured = "97.0"'),
            "example.sales 2024 has two waivers of kurtosis on price",
            id="two waivers of one check",
        ),
        pytest.param(
            (ENTRY + ENTRY).replace('column_name = "price"\n', ""),
            "has two waivers of kurtosis on the table",
            id="two waivers of one table check",
        ),
    ],
)
def test_a_bad_waiver_fails_clearly(tmp_path: Path, text: str, expected: str) -> None:
    path = tmp_path / "waivers.toml"
    path.write_text(text, encoding="utf-8")

    with pytest.raises(WaiverError) as raised:
        load_waivers(path=path)

    assert expected in str(raised.value)
    assert str(path) in str(raised.value)


def test_a_missing_file_fails_clearly(tmp_path: Path) -> None:
    with pytest.raises(WaiverError) as raised:
        load_waivers(path=tmp_path / "waivers.toml")

    assert "not readable as TOML" in str(raised.value)

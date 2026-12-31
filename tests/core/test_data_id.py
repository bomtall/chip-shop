import platform
import sys
from pathlib import Path

import pytest
from pydantic import ValidationError

from fryer.core.data_id import (
    DataIdError,
    DataIdParts,
    config_hash,
    data_id,
    environment_hash,
    inputs_hash,
    interpreter,
    locked_export,
)
from fryer.core.ids import ContentHash
from fryer.core.load import load_declaration
from tests.core.declarations import (
    ARTICLE_PAGES,
    DERIVED,
    DISCOVERED,
    MINIMAL,
    write_declaration,
)

REPO = Path(__file__).parents[2]
# Columns whose order can be swapped, and a date a suite can judge
SALES = (
    MINIMAL
    + '\n[table.columns.price]\ndtype = "i64"\n'
    + '\n[table.columns.sold_on]\ndtype = "date"\nkind = "event_date"\n'
)
A, B, C = (ContentHash(letter * 64) for letter in "abc")
ID = '[table.columns.id]\ndtype = "str"\n'
PRICE = '[table.columns.price]\ndtype = "i64"\n'
ID_THEN_PRICE, PRICE_THEN_ID = f"{ID}\n{PRICE}", f"{PRICE}\n{ID}"


def _config(*, root: Path, name: str, text: str) -> str:
    root.mkdir()
    path = write_declaration(directory=root, name=name, text=text)
    return config_hash(declaration=load_declaration(path=path))


def _sales(*, root: Path, text: str) -> str:
    return _config(root=root, name="example.sales", text=text)


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ('description = "Synthetic sales."', 'description = "Sales, made up."'),
        ('licence = "OGL-3.0"', 'licence = "OGL-3.0, with conditions"'),
        ('attribution = "Synthetic"', 'attribution = "Nobody"'),
        ('attribution = "Synthetic"\n', 'attribution = "Synthetic"\ndisplay = false\n'),
        (
            'attribution = "Synthetic"\n',
            'attribution = "Synthetic"\nverify = "keys:3"\n',
        ),
        (
            'primary_key = ["id"]\n',
            (
                'primary_key = ["id"]\n'
                '[[table.validators]]\nname = "row_count_bounds"\n'
                "params = { low = 1, high = 9 }\n"
            ),
        ),
        (
            'primary_key = ["id"]\n',
            'primary_key = ["id"]\nsuites = ["yearly_series"]\n',
        ),
        (
            '[table.columns.price]\ndtype = "i64"\n',
            ('[table.columns.price]\ndtype = "i64"\nbounds = { median = [1, 9] }\n'),
        ),
        (
            '[table.columns.price]\ndtype = "i64"\n',
            '[table.columns.price]\ndtype = "i64"\nalso_named = ["Price Paid"]\n',
        ),
        (
            'terms = "https://data.example.org/terms"\n',
            'terms = "https://data.example.org/terms"\nobey_robots = true\n',
        ),
        (
            'primary_key = ["id"]\n',
            'primary_key = ["id"]\nrepeats_keys = false\n',
        ),
        (
            '[table.columns.price]\ndtype = "i64"\n',
            '[table.columns.price]\ndtype = "i64"\nabsent_from = []\n',
        ),
        (
            'kind = "event_date"\n',
            'kind = "event_date"\ntime_format_in = {}\n',
        ),
        (
            'terms = "https://data.example.org/terms"\n',
            'terms = "https://data.example.org/terms"\nmax_shrink = 0.2\n',
        ),
        (
            'description = "Synthetic sales."\nlicence = "OGL-3.0"\n',
            'licence = "OGL-3.0"\ndescription = "Synthetic sales."\n',
        ),
        (
            'terms = "https://data.example.org/terms"\n',
            'terms = "https://data.example.org/terms"\ninterval = "PT6H"\n',
        ),
        (
            'terms = "https://data.example.org/terms"',
            'terms = "https://data.example.org/licence"',
        ),
        (
            'terms = "https://data.example.org/terms"\n',
            'terms = "https://data.example.org/terms"\nobey_robots = false\n',
        ),
        (
            'hosts = ["data.example.org"]',
            'hosts = ["data.example.org", "files.example.org"]',
        ),
    ],
    ids=[
        "the description",
        "the licence",
        "the attribution",
        "whether it may be shown",
        "the proof level",
        "its validators",
        "its suites",
        "a column's bounds",
        "another name a column may have",
        "how far its raw file may shrink",
        "a default written out",
        "that its source repeats no key, written out",
        "that no key's file lacks a column, written out",
        "that no key's file writes a date otherwise, written out",
        "the order of fields",
        "how often it is fetched",
        "where its terms are",
        "whether robots.txt is obeyed",
        "the hosts it may be fetched from",
    ],
)
def test_what_cannot_change_a_key_keeps_the_config_hash(
    tmp_path: Path, old: str, new: str
) -> None:
    assert old in SALES
    before = _sales(root=tmp_path / "before", text=SALES)

    assert _sales(root=tmp_path / "after", text=SALES.replace(old, new, 1)) == before


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ("sales-{key}.csv", "sales-{key}.tsv"),
        ('start = "2020"', 'start = "2021"'),
        ('start = "2020"\n', 'start = "2020"\nlag_steps = 1\n'),
        (
            '[table.columns.price]\ndtype = "i64"',
            '[table.columns.price]\ndtype = "f64"\ndigits = 6',
        ),
        (
            '[table.columns.id]\ndtype = "str"\n',
            '[table.columns.id]\ndtype = "str"\nmap = { A = "a" }\n',
        ),
        (
            '[table.columns.id]\ndtype = "str"\n',
            '[table.columns.id]\ndtype = "str"\nkind = "postcode"\n',
        ),
        (ID_THEN_PRICE, PRICE_THEN_ID),
        (
            '[table.columns.id]\ndtype = "str"\n',
            '[table.columns.id]\ndtype = "str"\nsource_name = "Sale ID"\n',
        ),
        (
            '[table.columns.id]\ndtype = "str"\n',
            '[table.columns.id]\ndtype = "date"\ntime_format = "%d/%m/%Y"\n',
        ),
        (
            '[table.columns.price]\ndtype = "i64"\n',
            '[table.columns.price]\ndtype = "i64"\nfirst_key = "2021"\n',
        ),
        (
            '[table.columns.price]\ndtype = "i64"\n',
            '[table.columns.price]\ndtype = "i64"\nlast_key = "2023"\n',
        ),
        (
            'primary_key = ["id"]\n',
            'primary_key = ["id"]\nrepeats_keys = true\n',
        ),
        (
            '[table.columns.price]\ndtype = "i64"\n',
            '[table.columns.price]\ndtype = "i64"\nabsent_from = ["2021"]\n',
        ),
        (
            'kind = "event_date"\n',
            'kind = "event_date"\ntime_format_in = { "2021" = "%d/%m/%Y" }\n',
        ),
    ],
    ids=[
        "the url",
        "the first key",
        "the lag",
        "a column type",
        "a mapping of codes",
        "a column kind",
        "the order of columns",
        "the name a column has in the source",
        "how a date is written",
        "the first key whose file has a column",
        "the last key whose file has a column",
        "that its source repeats keys",
        "a key whose file lacks a column",
        "how a key's file writes a date",
    ],
)
def test_what_can_change_a_key_changes_the_config_hash(
    tmp_path: Path, old: str, new: str
) -> None:
    assert old in SALES
    before = _sales(root=tmp_path / "before", text=SALES)

    assert _sales(root=tmp_path / "after", text=SALES.replace(old, new, 1)) != before


@pytest.mark.parametrize(
    ("old", "new", "same"),
    [
        ('media_type = "text/html"', 'media_type = "application/xhtml+xml"', True),
        (
            'url = "https://data.example.org/releases"',
            'url = "https://data.example.org/files"',
            False,
        ),
    ],
    ids=["the type its listing is served as", "where its listing is"],
)
def test_only_where_a_listing_is_is_in_the_config_hash(
    tmp_path: Path, old: str, new: str, *, same: bool
) -> None:
    # A listing chooses which keys there are, but its media type only refuses
    # a page, as an error page is refused
    listed = MINIMAL.replace(
        'kind = "range"\nstep = "year"\nstart = "2020"\n', DISCOVERED, 1
    )
    assert old in listed
    before = _sales(root=tmp_path / "before", text=listed)

    after = _sales(root=tmp_path / "after", text=listed.replace(old, new, 1))

    assert (after == before) is same


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ('"example.areas" = "latest"', '"example.areas" = "same"'),
        ("fryer.derive.sales:by_area", "fryer.derive.sales:by_region"),
    ],
    ids=["a mapping", "the build"],
)
def test_what_a_derived_asset_reads_and_runs_is_in_its_config_hash(
    tmp_path: Path, old: str, new: str
) -> None:
    name = "derived.sales_by_area"
    before = _config(root=tmp_path / "before", name=name, text=DERIVED)

    after = _config(
        root=tmp_path / "after", name=name, text=DERIVED.replace(old, new, 1)
    )

    assert after != before


def test_the_environment_hash_follows_the_packages_and_python() -> None:
    same = environment_hash(export="polars==2.0.0\n", python="cpython 3.14.8")

    assert environment_hash(export="polars==2.0.0\n", python="cpython 3.14.8") == same
    assert environment_hash(export="polars==2.0.1\n", python="cpython 3.14.8") != same
    assert environment_hash(export="polars==2.0.0\n", python="cpython 3.15.0") != same


def test_the_export_lists_runtime_packages_but_no_dev_tools() -> None:
    export = locked_export(project=REPO)

    assert "polars==" in export
    assert "pydantic==" in export
    assert "--hash=sha256:" in export
    assert not any(tool in export for tool in ("ruff==", "pytest==", "hypothesis=="))
    assert "uv export" not in export


def test_the_export_needs_uv(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("shutil.which", lambda _: None)

    with pytest.raises(DataIdError) as raised:
        locked_export(project=REPO)

    assert "uv is not on PATH, so the locked packages cannot be listed" in str(
        raised.value
    )


def test_an_export_uv_cannot_make_is_refused(tmp_path: Path) -> None:
    # A project with no lock, as --frozen never writes one
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "example"\nversion = "0"\n', encoding="utf-8"
    )

    with pytest.raises(DataIdError) as raised:
        locked_export(project=tmp_path)

    assert f"uv export failed in {tmp_path}: error: Unable to find lockfile" in str(
        raised.value
    )


@pytest.mark.parametrize("setting", ["UV_LOCKED", "UV_FROZEN"])
def test_a_callers_lock_setting_adds_nothing_to_a_refusal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, setting: str
) -> None:
    # CI sets UV_LOCKED, which uv would otherwise warn it ignores
    monkeypatch.setenv(setting, "1")
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "example"\nversion = "0"\n', encoding="utf-8"
    )

    with pytest.raises(DataIdError) as raised:
        locked_export(project=tmp_path)

    assert str(raised.value).startswith(
        f"uv export failed in {tmp_path}: error: Unable to find lockfile"
    )


def test_the_interpreter_names_its_version_build_and_platform() -> None:
    assert interpreter() == (
        f"{sys.implementation.name} {platform.python_version()}{sys.abiflags}"
        f" {platform.system()} {platform.machine()}"
    )


def test_the_inputs_hash_is_the_content_read_in_any_order() -> None:
    first = inputs_hash(
        inputs={"example.sales": {"2024": A}, "example.areas": {"2025": B}}
    )

    again = inputs_hash(
        inputs={"example.areas": {"2025": B}, "example.sales": {"2024": A}}
    )

    assert again == first
    assert (
        inputs_hash(inputs={"example.sales": {"2024": C}, "example.areas": {"2025": B}})
        != first
    )
    assert (
        inputs_hash(inputs={"example.sales": {"2023": A}, "example.areas": {"2025": B}})
        != first
    )


def _parts(*, changed: str) -> DataIdParts:
    hashes = dict.fromkeys(DataIdParts.model_fields, "0" * 64)
    if changed:
        hashes[changed] = "1" * 64
    return DataIdParts.model_validate(hashes)


@pytest.mark.parametrize("part", list(DataIdParts.model_fields))
def test_each_part_changes_the_data_id(part: str) -> None:
    unchanged = data_id(parts=_parts(changed=""))

    assert data_id(parts=_parts(changed="")) == unchanged
    assert data_id(parts=_parts(changed=part)) != unchanged


def test_a_part_is_a_whole_sha256() -> None:
    hashes = dict.fromkeys(DataIdParts.model_fields, "0" * 64)

    with pytest.raises(ValidationError) as raised:
        DataIdParts.model_validate({**hashes, "code_hash": "0" * 63})

    assert "code_hash\n  String should have at least 64 characters" in str(raised.value)


def test_a_source_without_a_table_has_a_config_hash(tmp_path: Path) -> None:
    name = "news.article_pages"
    before = _config(root=tmp_path / "before", name=name, text=ARTICLE_PAGES)

    after = _config(
        root=tmp_path / "after",
        name=name,
        text=ARTICLE_PAGES.replace('format = "web_archive"', 'format = "bytes"', 1),
    )

    assert after != before


def test_a_label_of_a_code_changes_the_hash_but_the_order_of_codes_does_not(
    tmp_path: Path,
) -> None:
    def mapped(*, root: Path, codes: str) -> str:
        return _sales(
            root=root, text=SALES.replace(ID, f"{ID}map = {{ {codes} }}\n", 1)
        )

    first = mapped(root=tmp_path / "first", codes='A = "a", B = "b"')

    assert mapped(root=tmp_path / "reordered", codes='B = "b", A = "a"') == first
    assert mapped(root=tmp_path / "relabelled", codes='A = "a", B = "c"') != first


def test_a_hash_is_written_in_lower_case_hex() -> None:
    hashes = dict.fromkeys(DataIdParts.model_fields, "0" * 64)

    with pytest.raises(ValidationError) as raised:
        DataIdParts.model_validate({**hashes, "code_hash": "A" * 64})

    assert "is not written in lower-case hex" in str(raised.value)


def test_the_digits_of_a_float_are_in_its_config_hash(tmp_path: Path) -> None:
    def floats(*, root: Path, digits: int) -> str:
        price = f'[table.columns.price]\ndtype = "f64"\ndigits = {digits}\n'
        return _sales(root=root, text=SALES.replace(PRICE, price, 1))

    assert floats(root=tmp_path / "six", digits=6) != floats(
        root=tmp_path / "eight", digits=8
    )

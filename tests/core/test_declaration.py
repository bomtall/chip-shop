from datetime import timedelta
from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import (
    REPEAT,
    Access,
    AssetFormat,
    CollectedKeys,
    DiscoveredKeys,
    DType,
    ItemListing,
    NewestKeys,
    NewestListing,
    PageListing,
    ProofKind,
    ProofLevel,
    SourceFormat,
    proof_level,
)
from fryer.core.load import DeclarationError, load_declaration
from fryer.core.period import Step
from tests.core.declarations import (
    AFTER,
    AFTER_SPREADSHEET,
    ARTICLE_PAGES,
    BEFORE,
    BEFORE_SPREADSHEET,
    CAPITALS_SPREADSHEET,
    DATASETS,
    DERIVED,
    DISCOVERED,
    ELSEWHERE,
    ELSEWHERE_MAP,
    ELSEWHERE_SPREADSHEET,
    FEED_ITEMS,
    FLAGGED_PERIOD_SPREADSHEET,
    FLAGGED_SPREADSHEET,
    GOVUK_SPREADSHEET,
    GROUP_COLUMN,
    GROUPED_MAP,
    GROUPED_SPREADSHEET,
    GROUPS,
    HOMES_UNIT,
    KEYLESS,
    KEYLESS_SPREADSHEET,
    LAST_QUARTER,
    MARKED_FLAG,
    MARKED_SPREADSHEET,
    MEMBERS,
    MINIMAL,
    MONTHS,
    MONTHS_SPREADSHEET,
    NEWEST,
    PART_YEAR_FLAG,
    PART_YEARS_SPREADSHEET,
    PERIOD_SPREADSHEET,
    PROVISIONAL_FLAG,
    QUARTER_COLUMN,
    QUARTER_SPREADSHEET,
    QUARTERS,
    ROLLING,
    ROLLING_SPREADSHEET,
    SPREADSHEET,
    SUBTOTALS,
    SUBTOTALS_SPREADSHEET,
    UNIT_SPREADSHEET,
    WIDE_SPREADSHEET,
    derived,
    newest,
    ranged,
    write_declaration,
)

if TYPE_CHECKING:
    from pathlib import Path


def _problems(*, path: Path) -> str:
    with pytest.raises(DeclarationError) as raised:
        load_declaration(path=path)
    return str(raised.value)


def test_land_registry_loads() -> None:
    declaration = load_declaration(path=DATASETS / "land_registry.price_paid.toml")

    assert declaration.name == "land_registry.price_paid"
    assert declaration.source is not None
    assert declaration.source.hosts == (
        "prod.publicdata.landregistry.gov.uk.s3-website-eu-west-1.amazonaws.com",
        "prod1.publicdata.landregistry.gov.uk.s3-website-eu-west-1.amazonaws.com",
    )
    assert declaration.source.params == {"media_type": "text/csv"}
    assert declaration.table is not None
    assert declaration.table.columns["date"].time_format == "%Y-%m-%d %H:%M"
    assert list(declaration.table.columns)[:4] == [
        "id_transaction",
        "price",
        "date",
        "postcode",
    ]
    assert declaration.table.columns["tenure_duration"].map == {
        "F": "freehold",
        "L": "leasehold",
        "U": "unknown",
    }


def test_defaults(tmp_path: Path) -> None:
    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.sales", text=MINIMAL)
    )

    assert declaration.access is Access.OPEN
    assert declaration.format is AssetFormat.TABLE
    assert declaration.display
    assert declaration.verify == "full"
    assert declaration.source is not None
    assert declaration.source.obey_robots
    assert declaration.source.format is SourceFormat.BYTES
    assert declaration.source.interval == timedelta(days=1)


def test_derived_loads(tmp_path: Path) -> None:
    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="derived.sales_by_area", text=DERIVED
        )
    )

    assert declaration.source is None
    assert declaration.reads == {"example.sales": "same", "example.areas": "latest"}
    assert declaration.build == "fryer.derive.sales:by_area"


def test_news_feed_loads(tmp_path: Path) -> None:
    items = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="news.feed_items", text=FEED_ITEMS
        )
    )
    pages = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="news.article_pages", text=ARTICLE_PAGES
        )
    )

    assert items.source is not None
    assert items.source.interval == timedelta(minutes=15)
    assert items.keys == CollectedKeys(kind="collected", window="day")
    assert not items.display
    assert pages.source is not None
    assert pages.source.format == "web_archive"
    assert pages.source.reads == {"news.feed_items": "same"}
    assert pages.table is None


@pytest.mark.parametrize(
    ("name", "old", "new", "expected"),
    [
        pytest.param(
            "example.sales",
            'licence = "OGL-3.0"',
            'license = "OGL-3.0"',
            "license: Extra inputs are not permitted",
            id="misspelt field",
        ),
        pytest.param(
            "example.sales",
            'attribution = "Synthetic"\n',
            "",
            "attribution: Field required",
            id="missing field",
        ),
        pytest.param(
            "Example Sales",
            'name = "example.sales"',
            'name = "Example Sales"',
            "name: 'Example Sales' is not a name",
            id="bad name",
        ),
        pytest.param(
            "raw.sales",
            'name = "example.sales"',
            'name = "raw.sales"',
            "raw is not free as a namespace",
            id="raw namespace",
        ),
        pytest.param(
            "example.sales.north",
            'name = "example.sales"',
            'name = "example.sales.north"',
            "name: 'example.sales.north' is not a name: a namespace and an asset",
            id="three-part name",
        ),
        pytest.param(
            "example.sales",
            'hosts = ["data.example.org"]',
            'hosts = ["other.example.org"]',
            "source: url is on data.example.org, which is not in source.hosts",
            id="undeclared host",
        ),
        pytest.param(
            "example.sales",
            'url = "https://data.example.org/sales-{key}.csv"',
            'url = "ftp://data.example.org/sales-{key}.csv"',
            "source: url must be http or https, not ftp",
            id="not http",
        ),
        pytest.param(
            "example.sales",
            'terms = "https://data.example.org/terms"',
            'terms = "https://data.example.org/terms"\ninterval = "PT0S"',
            "source: interval must be longer than zero",
            id="zero interval",
        ),
        pytest.param(
            "example.sales",
            'kind = "range"',
            'kind = "weekly"',
            "keys: Input tag 'weekly' found using 'kind' does not match",
            id="unknown key kind",
        ),
        pytest.param(
            "example.sales",
            'dtype = "str"',
            'dtype = "string"',
            "table.columns.id.dtype: Input should be",
            id="unknown dtype",
        ),
        pytest.param(
            "example.sales",
            'dtype = "str"',
            'dtype = "i64"\nmap = { A = "a" }',
            "map turns codes into labels, so dtype must be str, not i64",
            id="map on a number",
        ),
        pytest.param(
            "example.sales",
            'dtype = "str"',
            'dtype = "i64"\ntime_format = "%Y"',
            "time_format says how a date or datetime is written, so dtype must be"
            " date or datetime, not i64",
            id="time format on a number",
        ),
        pytest.param(
            "example.sales",
            'dtype = "str"',
            'dtype = "str"\nmap = {}',
            "table.columns.id.map: Dictionary should have at least 1 item",
            id="empty map",
        ),
        pytest.param(
            "example.sales",
            'dtype = "str"',
            'dtype = "str"\n\n[table.columns.code]\ndtype = "str"\nsource_name = "id"',
            "table: more than one column is read from id",
            id="two columns from one source column",
        ),
        pytest.param(
            "example.sales",
            'dtype = "str"',
            'dtype = "str"\n\n[table.columns.code]\ndtype = "str"\nalso_named = ["id"]',
            "table: more than one column is read from id",
            id="a column also named as another is",
        ),
        pytest.param(
            "example.sales",
            'dtype = "str"',
            'dtype = "str"\nalso_named = ["id"]',
            "table: more than one column is read from id",
            id="a column also named as itself",
        ),
        pytest.param(
            "example.sales",
            'primary_key = ["id"]',
            'primary_key = ["missing"]',
            "table: primary_key names missing, not in columns",
            id="primary key not a column",
        ),
        pytest.param(
            "example.sales",
            'attribution = "Synthetic"',
            'attribution = "Synthetic"\nverify = "some"',
            "verify: 'some' is not a proof level",
            id="bad proof level",
        ),
        pytest.param(
            "example.sales",
            'attribution = "Synthetic"',
            'attribution = "Synthetic"\naccess = "private"',
            "access: Input should be 'open'",
            id="unknown access class",
        ),
        pytest.param(
            "example.sales",
            'attribution = "Synthetic"',
            'attribution = "Synthetic"\nreads = { "example.other" = "same" }',
            "give either [source]",
            id="source and reads",
        ),
        pytest.param(
            "example.sales",
            '[keys]\nkind = "range"\nstep = "year"\nstart = "2020"\n',
            "",
            "[keys] goes with [source]",
            id="source without keys",
        ),
        pytest.param(
            "example.sales",
            'attribution = "Synthetic"',
            'attribution = "Synthetic"\nbuild = "elsewhere.sales:clean"',
            "build: 'elsewhere.sales:clean' is not a build",
            id="build outside fryer",
        ),
        pytest.param(
            "example.sales",
            "[table.columns.id]",
            "[table.columns.Id]",
            "table.columns.Id.[key]: 'Id' is not a name",
            id="bad column name",
        ),
        pytest.param(
            "example.sales",
            'kind = "range"\nstep = "year"\nstart = "2020"',
            'kind = "static"\nvalues = ["north", "north"]',
            "keys.static: values lists a key more than once",
            id="repeated static key",
        ),
        pytest.param(
            "example.sales",
            'primary_key = ["id"]',
            'primary_key = ["id", "id"]',
            "table: primary_key names a column more than once",
            id="repeated primary key column",
        ),
        pytest.param(
            "example.sales",
            'attribution = "Synthetic"',
            'attribution = "Synthetic"\nformat = "index"',
            "an index is built from other assets",
            id="index from a source",
        ),
        pytest.param(
            "example.sales",
            'name = "example.sales"',
            'name = "example.sales',
            "not valid TOML",
            id="bad toml",
        ),
        pytest.param(
            "wrong",
            "",
            "",
            "named after its asset, so this one must be example.sales.toml",
            id="file name",
        ),
        pytest.param(
            "example.sales",
            'start = "2020"',
            'start = ""',
            "at least 1 character",
            id="empty key",
        ),
    ],
)
def test_bad_file_fails_clearly(
    tmp_path: Path, name: str, old: str, new: str, expected: str
) -> None:
    assert old in MINIMAL
    path = write_declaration(
        directory=tmp_path, name=name, text=MINIMAL.replace(old, new, 1)
    )

    problems = _problems(path=path)

    assert problems.startswith(f"{path}:")
    assert expected in problems


def test_derived_without_build_fails(tmp_path: Path) -> None:
    text = DERIVED.replace('build = "fryer.derive.sales:by_area"\n', "", 1)
    path = write_declaration(
        directory=tmp_path, name="derived.sales_by_area", text=text
    )

    assert "an asset built from others needs a build function" in _problems(path=path)


def test_derived_with_unknown_mapping_fails(tmp_path: Path) -> None:
    text = DERIVED.replace(
        '"example.areas" = "latest"', '"example.areas" = "newest"', 1
    )
    path = write_declaration(
        directory=tmp_path, name="derived.sales_by_area", text=text
    )

    assert "reads.example.areas: Input should be 'same', 'rollup'" in _problems(
        path=path
    )


def test_build_without_table_fails(tmp_path: Path) -> None:
    text = MINIMAL.split("[table]", maxsplit=1)[0].replace(
        'attribution = "Synthetic"',
        'attribution = "Synthetic"\nbuild = "fryer.clean.sales:clean"',
        1,
    )
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert "build makes a table, so it needs [table]" in _problems(path=path)


def test_derived_without_table_fails(tmp_path: Path) -> None:
    path = write_declaration(
        directory=tmp_path,
        name="derived.sales_by_area",
        text=DERIVED.split("[table]", maxsplit=1)[0],
    )

    assert "a table built from others needs [table]" in _problems(path=path)


@pytest.mark.parametrize("verify", ["full", "examples", "keys:3"])
def test_proof_levels_load(tmp_path: Path, verify: str) -> None:
    text = MINIMAL.replace(
        'attribution = "Synthetic"',
        f'attribution = "Synthetic"\nverify = "{verify}"',
        1,
    )

    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.sales", text=text)
    )

    assert declaration.verify == verify
    # Read as its kind and count, and written back as it was given
    assert declaration.proof().named() == verify


def test_a_keys_proof_level_counts_its_keys() -> None:
    assert proof_level(verify="keys:12") == ProofLevel(kind=ProofKind.KEYS, keys=12)


@pytest.mark.parametrize(
    "keys",
    [
        'kind = "static"\nvalues = ["north", "south"]',
        DISCOVERED,
        'kind = "range"\nstep = "month"\nstart = "2020-01"\nlag_steps = 6',
    ],
    ids=["static", "discovered", "range with a lag"],
)
def test_key_kinds_load(tmp_path: Path, keys: str) -> None:
    text = MINIMAL.replace('kind = "range"\nstep = "year"\nstart = "2020"', keys, 1)
    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.sales", text=text)
    )

    assert declaration.keys is not None
    assert declaration.keys.kind == keys.split('"')[1]


def test_reads_a_raw_asset(tmp_path: Path) -> None:
    text = DERIVED.replace(
        '"example.areas" = "latest"', '"raw.models.embedder" = "latest"', 1
    )
    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="derived.sales_by_area", text=text
        )
    )

    assert declaration.reads == {
        "example.sales": "same",
        "raw.models.embedder": "latest",
    }


def test_reads_a_bad_name_fails(tmp_path: Path) -> None:
    text = DERIVED.replace(
        '"example.areas" = "latest"', '"raw.example.areas.extra" = "latest"', 1
    )
    path = write_declaration(
        directory=tmp_path, name="derived.sales_by_area", text=text
    )

    assert (
        "reads.raw.example.areas.extra.[key]: 'example.areas.extra' is not a name"
        in _problems(path=path)
    )


@pytest.mark.parametrize(
    ("field", "value", "expected"),
    [
        pytest.param("name", "prïces.sales", "is not a name", id="non-ascii name"),
        pytest.param("name", "Example.sales", "is not a name", id="capital in name"),
        pytest.param("name", "1example.sales", "is not a name", id="leading digit"),
        pytest.param(
            "name", "_example.sales", "is not a name", id="leading underscore"
        ),
        pytest.param("name", "example.", "is not a name", id="no asset"),
        pytest.param("name", "example", "is not a name", id="no namespace"),
        pytest.param("verify", "keys:0", "is not a proof level", id="no keys"),
        pytest.param("verify", "keys:²", "is not a proof level", id="superscript"),
        pytest.param("verify", "keys:", "is not a proof level", id="no count"),
        pytest.param("verify", "keys:-1", "is not a proof level", id="negative"),
        pytest.param("build", "fryer:clean", "is not a build", id="no module"),
        pytest.param("build", "fryer.clean.sales", "is not a build", id="no function"),
        pytest.param("build", "fryer..sales:clean", "is not a build", id="empty part"),
        pytest.param("build", "fryer.clean:Clean", "is not a build", id="capital"),
        pytest.param("build", "fryerx.clean:fn", "is not a build", id="other package"),
    ],
)
def test_bad_words_fail(tmp_path: Path, field: str, value: str, expected: str) -> None:
    text = MINIMAL.replace(
        'attribution = "Synthetic"',
        f'attribution = "Synthetic"\n{field} = "{value}"',
        1,
    )
    if field == "name":
        text = text.replace('name = "example.sales"\n', "", 1)
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert f"{field}: {value!r} {expected}" in _problems(path=path)


def test_a_start_of_the_wrong_shape_is_refused(tmp_path: Path) -> None:
    text = ranged(name="example.crimes", step="month", start="2024-5", lag_steps=0)
    path = write_declaration(directory=tmp_path, name="example.crimes", text=text)

    assert "keys.range: start '2024-5' is not a month key, such as 1995-01" in (
        _problems(path=path)
    )


@pytest.mark.parametrize(
    ("reads", "expected"),
    [
        (
            {"example.areas": "latest"},
            (
                "an asset built from others needs a same, rollup or all read to give it"
                " keys; latest only joins the newest key of an input"
            ),
        ),
        (
            {"example.sales": "all", "example.areas": "same"},
            "all makes one key, so it cannot be mixed with same or rollup reads",
        ),
        (
            {"example.sales": "all", "example.areas": "rollup"},
            "all makes one key, so it cannot be mixed with same or rollup reads",
        ),
    ],
    ids=["only latest", "all with same", "all with rollup"],
)
def test_reads_that_give_no_sensible_keys_are_refused(
    tmp_path: Path, reads: dict[str, str], expected: str
) -> None:
    text = derived(name="derived.summary", reads=reads)
    path = write_declaration(directory=tmp_path, name="derived.summary", text=text)

    assert expected in _problems(path=path)


def test_all_with_latest_loads(tmp_path: Path) -> None:
    text = derived(
        name="derived.summary",
        reads={"example.sales": "all", "example.areas": "latest"},
    )

    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="derived.summary", text=text)
    )

    assert declaration.reads == {"example.sales": "all", "example.areas": "latest"}


@pytest.mark.parametrize(
    ("column", "expected"),
    [
        ('dtype = "f64"', "an f64 column declares its digits"),
        ('dtype = "str"\ndigits = 6', "an f64 column declares its digits"),
        ('dtype = "f64"\ndigits = 0', "greater than or equal to 1"),
        ('dtype = "f64"\ndigits = 18', "less than or equal to 17"),
    ],
    ids=["a float without digits", "digits on text", "no digits", "too many digits"],
)
def test_digits_go_with_floats_only(tmp_path: Path, column: str, expected: str) -> None:
    text = MINIMAL.replace(
        '[table.columns.id]\ndtype = "str"', f"[table.columns.id]\n{column}", 1
    )
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert expected in _problems(path=path)


def test_a_float_with_its_digits_loads(tmp_path: Path) -> None:
    digits = 6
    text = MINIMAL + f'\n[table.columns.share]\ndtype = "f64"\ndigits = {digits}\n'

    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.sales", text=text)
    )

    assert declaration.table is not None
    assert declaration.table.columns["share"].digits == digits


def test_a_column_says_how_the_source_names_and_writes_it(tmp_path: Path) -> None:
    text = MINIMAL.replace(
        'dtype = "str"',
        'dtype = "str"\nsource_name = "Sale ID"\n\n[table.columns.sold]\n'
        'dtype = "date"\ntime_format = "%d/%m/%Y"',
        1,
    )
    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.sales", text=text)
    )

    assert declaration.table is not None
    assert declaration.table.columns["sold"].time_format == "%d/%m/%Y"
    assert declaration.table.source_names() == {"id": "Sale ID", "sold": "sold"}


def test_road_collisions_load_with_their_listing() -> None:
    declaration = load_declaration(path=DATASETS / "dft.road_collisions.toml")

    assert isinstance(declaration.keys, DiscoveredKeys)
    assert declaration.keys.step is Step.YEAR
    assert declaration.keys.listing.url.startswith("https://www.gov.uk/api/content/")
    assert declaration.table is not None
    assert declaration.table.header_row
    assert not declaration.table.quotes_empty_fields
    assert declaration.table.columns["speed_limit"].nulls == ("-1", "99")


def test_a_table_is_read_by_position_and_keeps_every_text(tmp_path: Path) -> None:
    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.sales", text=MINIMAL)
    )

    assert declaration.table is not None
    assert not declaration.table.header_row
    assert declaration.table.columns["id"].nulls == ()


def _discovering(*, listing: str, url: str) -> str:
    text = MINIMAL.replace(
        'kind = "range"\nstep = "year"\nstart = "2020"',
        DISCOVERED.replace("https://data.example.org/releases", listing, 1),
        1,
    )
    return text.replace("https://data.example.org/sales-{key}.csv", url, 1)


@pytest.mark.parametrize(
    ("listing", "url", "expected"),
    [
        pytest.param(
            "https://www.example.org/releases",
            "https://data.example.org/sales-{key}.csv",
            "keys.listing.url is on www.example.org, which is not in source.hosts",
            id="listing on an undeclared host",
        ),
        pytest.param(
            "ftp://data.example.org/releases",
            "https://data.example.org/sales-{key}.csv",
            "keys.listing.url must be http or https, not ftp",
            id="listing not on the web",
        ),
        pytest.param(
            "data.example.org/releases",
            "https://data.example.org/sales-{key}.csv",
            "keys.listing.url must be http or https, not missing",
            id="listing without a scheme",
        ),
        pytest.param(
            "https://data.example.org/releases",
            "https://data.example.org/sales.csv",
            "needs {key} in it once, with text after it where a key ends",
            id="url without a key",
        ),
        pytest.param(
            "https://data.example.org/releases",
            "https://data.example.org/{key}/sales-{key}.csv",
            "needs {key} in it once",
            id="url with two keys",
        ),
        pytest.param(
            "https://data.example.org/releases",
            "https://data.example.org/sales-{key}",
            "with text after it where a key ends",
            id="url ending in its key",
        ),
    ],
)
def test_a_listing_must_be_able_to_find_keys(
    tmp_path: Path, listing: str, url: str, expected: str
) -> None:
    path = write_declaration(
        directory=tmp_path,
        name="example.sales",
        text=_discovering(listing=listing, url=url),
    )

    assert expected in _problems(path=path)


def test_a_listing_with_no_source_url_is_refused(tmp_path: Path) -> None:
    text = _discovering(
        listing="https://data.example.org/releases",
        url="https://data.example.org/sales-{key}.csv",
    ).replace('url = "https://data.example.org/sales-{key}.csv"\n', "", 1)
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert "needs {key} in it once" in _problems(path=path)


ITEMS = """\
kind = "discovered"
step = "month"

[keys.listing]
kind = "arcgis_items"
url = "https://data.example.org/search?q=sales"
media_type = "application/json"
names = ["SALES_%b_%Y.zip"]
file_url = "https://data.example.org/items/{item}/data"
start = "2025-11"
"""


def _items(*, replace: tuple[str, str] = ("", "")) -> str:
    # MINIMAL, its keys listed as items, its url left out as an item gives each
    text = MINIMAL.replace(
        'kind = "range"\nstep = "year"\nstart = "2020"', ITEMS.replace(*replace), 1
    )
    return text.replace('url = "https://data.example.org/sales-{key}.csv"\n', "", 1)


def test_the_postcode_directory_loads_with_its_search() -> None:
    declaration = load_declaration(path=DATASETS / "ons.postcode_directory.toml")

    assert declaration.source is not None
    assert declaration.source.url is None
    assert isinstance(declaration.keys, DiscoveredKeys)
    assert declaration.keys.step is Step.MONTH
    assert isinstance(declaration.keys.listing, ItemListing)
    assert declaration.keys.listing.start == "2025-08"


def test_a_listing_of_items_needs_no_source_url(tmp_path: Path) -> None:
    path = write_declaration(directory=tmp_path, name="example.sales", text=_items())

    declaration = load_declaration(path=path)

    assert isinstance(declaration.keys, DiscoveredKeys)
    assert isinstance(declaration.keys.listing, ItemListing)
    assert declaration.keys.listing.names == ("SALES_%b_%Y.zip",)


@pytest.mark.parametrize(
    ("replace", "expected"),
    [
        pytest.param(
            ('start = "2025-11"', 'start = "2025"'),
            "listing.start '2025' is not a month key, such as 1995-01",
            id="a start of another step",
        ),
        pytest.param(
            ("https://data.example.org/items/", "https://www.example.org/items/"),
            "keys.listing.file_url is on www.example.org, which is not in source.hosts",
            id="files on an undeclared host",
        ),
        pytest.param(
            ("https://data.example.org/items/", "ftp://data.example.org/items/"),
            "keys.listing.file_url must be http or https, not ftp",
            id="files not on the web",
        ),
        pytest.param(
            ("items/{item}/data", "items/data"),
            "keys.listing.file_url needs {item} in it once, for an item's id",
            id="files without an item",
        ),
        pytest.param(
            ("items/{item}/data", "items/{item}/{item}"),
            "keys.listing.file_url needs {item} in it once",
            id="files with two items",
        ),
        pytest.param(
            ("https://data.example.org/search", "https://www.example.org/search"),
            "keys.listing.url is on www.example.org, which is not in source.hosts",
            id="a search on an undeclared host",
        ),
        pytest.param(
            ('names = ["SALES_%b_%Y.zip"]', "names = []"),
            "listing.arcgis_items.names: Tuple should have at least 1 item",
            id="no names",
        ),
    ],
)
def test_a_listing_of_items_must_be_able_to_find_each_keys_file(
    tmp_path: Path, replace: tuple[str, str], expected: str
) -> None:
    path = write_declaration(
        directory=tmp_path, name="example.sales", text=_items(replace=replace)
    )

    assert expected in _problems(path=path)


def test_a_listing_of_items_with_a_source_url_is_refused(tmp_path: Path) -> None:
    # It would name a second place for each key's file
    text = _items().replace(
        'fetch = "http_file"\n',
        'fetch = "http_file"\nurl = "https://data.example.org/sales-{key}.csv"\n',
        1,
    )
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert "a listing of items gives each key its item's url" in _problems(path=path)


PAGES = """\
kind = "discovered"
step = "month"

[keys.listing]
kind = "wordpress_pages"
url = "https://data.example.org/wp-json/wp/v2/pages?parent=7"
media_type = "application/json"
names = ["Monthly sales %B %Y"]
suffix = ".csv"
start = "2025-11"
"""


def _pages(*, replace: tuple[str, str] = ("", "")) -> str:
    # MINIMAL, its keys listed by pages' links, its url left out as a link
    # gives each
    text = MINIMAL.replace(
        'kind = "range"\nstep = "year"\nstart = "2020"', PAGES.replace(*replace), 1
    )
    return text.replace('url = "https://data.example.org/sales-{key}.csv"\n', "", 1)


@pytest.mark.parametrize(
    "asset",
    [
        "nhs_england.ae_attendances_and_emergency_admissions",
        "nhs_england.cancelled_elective_operations",
        "nhs_england.vte_risk_assessment",
    ],
)
def test_nhs_englands_statistics_load_with_their_pages(asset: str) -> None:
    declaration = load_declaration(path=DATASETS / f"{asset}.toml")

    assert declaration.source is not None
    assert declaration.source.url is None
    assert isinstance(declaration.keys, DiscoveredKeys)
    assert isinstance(declaration.keys.listing, PageListing)
    assert declaration.keys.listing.url.startswith(
        "https://www.england.nhs.uk/statistics/wp-json/wp/v2/pages?parent="
    )
    assert declaration.keys.listing.suffix == ".csv"


def test_a_listing_of_pages_needs_no_source_url(tmp_path: Path) -> None:
    path = write_declaration(directory=tmp_path, name="example.sales", text=_pages())

    declaration = load_declaration(path=path)

    assert isinstance(declaration.keys, DiscoveredKeys)
    assert isinstance(declaration.keys.listing, PageListing)
    assert declaration.keys.listing.names == ("Monthly sales %B %Y",)
    assert declaration.keys.listing.start == "2025-11"


# A column of the day each file was published as a revision of its month,
# which a source of publications declares, and how its source names its fetch
REVISED_ON = """
[table.columns.revised_on]
dtype = "date"
source_name = "key_revised_on"
"""


# A listing of pages asked for some of their fields, with or without the day
# each was published
PARTLY = "pages?parent=7&_fields=link,content"
DATED = f"{PARTLY},date_gmt"


def _publications(*, text: str) -> str:
    return text.replace('fetch = "http_file"', 'fetch = "http_publications"', 1)


@pytest.mark.parametrize(
    "url",
    ["pages?parent=7", DATED, "pages?parent=7&_fields=id"],
    ids=["every field", "its fields with its date", "its parents"],
)
def test_a_source_of_publications_loads_with_a_listing_of_pages(
    tmp_path: Path, url: str
) -> None:
    # A listing of parents asks for their children's dates itself
    pages = _pages(replace=("pages?parent=7", url))
    text = _publications(text=pages) + REVISED_ON
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    declaration = load_declaration(path=path)

    assert declaration.source is not None
    assert declaration.source.fetch == "http_publications"
    assert declaration.table is not None
    assert declaration.table.columns["revised_on"].source_name == "key_revised_on"


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (
            _publications(text=MINIMAL) + REVISED_ON,
            (
                "keys: http_publications keys each revision by when the page"
                " linking to it was published, so its keys are discovered by a"
                " wordpress_pages listing"
            ),
        ),
        (
            _publications(text=_pages(replace=("pages?parent=7", PARTLY))) + REVISED_ON,
            (
                "keys.listing.url: http_publications keys each revision by when"
                " the page linking to it was published, so the listing asks for"
                " each page's date_gmt, which the url's _fields leaves out"
            ),
        ),
        (
            _publications(text=_pages()),
            (
                "table: http_publications keys each of a period's files apart, so"
                " the table declares a column read from key_revised_on"
            ),
        ),
    ],
    ids=["keys of a range", "pages not asked when published", "no column revised"],
)
def test_a_source_of_publications_it_cannot_tell_apart_is_refused(
    tmp_path: Path, text: str, expected: str
) -> None:
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert expected in _problems(path=path)


# A source of publications whose file holds its table in sections, read by the
# names each section's header gives, and the columns each row's section and
# period are read into
TERMS = 'terms = "https://data.example.org/terms"\n'
IN_SECTIONS = 'params = { sections = "Trusts; Others", section_total = "TOTAL" }\n'
SECTION_AND_PERIOD = """
[table.columns.kind]
dtype = "str"
source_name = "section"

[table.columns.month]
dtype = "date"
source_name = "period"
time_format = "%B %Y"
"""


def _sectioned(*, params: str, fetch: str, header_row: bool) -> str:
    dated = _pages(replace=("pages?parent=7", DATED))
    text = dated.replace('fetch = "http_file"', f'fetch = "{fetch}"', 1)
    text = text.replace(TERMS, TERMS + params, 1)
    if header_row:
        text = text.replace(
            'primary_key = ["id"]', 'primary_key = ["id"]\nheader_row = true'
        )
    return text + REVISED_ON + SECTION_AND_PERIOD


# The same on a workbook's sheet
ON_A_SHEET = IN_SECTIONS.replace(" }", ', sheet = "Figures" }')


@pytest.mark.parametrize("params", [IN_SECTIONS, ON_A_SHEET], ids=["text", "sheet"])
def test_a_source_of_publications_loads_with_its_file_in_sections(
    tmp_path: Path, params: str
) -> None:
    text = _sectioned(params=params, fetch="http_publications", header_row=True)
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    declaration = load_declaration(path=path)

    assert declaration.source is not None
    assert declaration.source.params["sections"] == "Trusts; Others"


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (
            _sectioned(params=IN_SECTIONS, fetch="http_file", header_row=True),
            (
                "source.params: params.sections is read by the config-driven build"
                " of http_publications alone"
            ),
        ),
        (
            _sectioned(
                params='params = { sections = "Trusts" }\n',
                fetch="http_publications",
                header_row=True,
            ),
            (
                "source.params: params.section_total is the labels the row that"
                " ends each section's rows, its total, gives"
            ),
        ),
        (
            _sectioned(params=IN_SECTIONS, fetch="http_publications", header_row=False),
            (
                "table: params.sections reads each section by the names its header"
                " gives, so header_row is true"
            ),
        ),
        (
            _sectioned(
                params=IN_SECTIONS, fetch="http_publications", header_row=True
            ).replace('source_name = "period"', 'source_name = "Month"'),
            (
                "table: params.sections reads each row's section and period into"
                " section, period, so the table declares a column read from each by"
                " its name alone, as period is not"
            ),
        ),
        (
            _sectioned(
                params=IN_SECTIONS.replace(" }", ', percentages = "id; share" }'),
                fetch="http_publications",
                header_row=True,
            ),
            (
                "source.params: params.percentages names id, share, which the table"
                " does not declare an f64"
            ),
        ),
        (
            _sectioned(
                params='params = { sheet = "Figures" }\n',
                fetch="http_publications",
                header_row=True,
            ),
            (
                "source.params: params.sheet names the sheet of a workbook a file in"
                " sections is on, so http_publications gives it only beside"
                " params.sections"
            ),
        ),
    ],
    ids=[
        "another pattern",
        "no total",
        "no header row",
        "no column of the period",
        "percentages not declared so",
        "a sheet of no sections",
    ],
)
def test_a_file_in_sections_that_would_not_be_read_as_it_says_is_refused(
    tmp_path: Path, text: str, expected: str
) -> None:
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert expected in _problems(path=path)


# A file in sections whose rows may give a mark in place of a period's
# figures, and the column the table reads each mark into
MARKED = IN_SECTIONS.replace(" }", ', marks = "-; Nil return" }')
MARK = """
[table.columns.marked_as]
dtype = "str"
source_name = "mark"
"""


def _marked(*, params: str, columns: str) -> str:
    return (
        _sectioned(params=params, fetch="http_publications", header_row=True) + columns
    )


def test_a_file_in_sections_of_marks_loads_with_a_column_of_them(
    tmp_path: Path,
) -> None:
    text = _marked(params=MARKED, columns=MARK)
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    declaration = load_declaration(path=path)

    assert declaration.table is not None
    assert declaration.table.source_names()["marked_as"] == "mark"


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (
            _marked(params=MARKED, columns=""),
            (
                "table: params.marks reads each group's mark into mark, so the"
                " table declares one column of text read from it by its name alone"
            ),
        ),
        (
            _marked(params=MARKED, columns=MARK.replace('"str"', '"i64"')),
            "table: params.marks reads each group's mark into mark",
        ),
        (
            _marked(params=IN_SECTIONS, columns=MARK),
            (
                "table: marked_as is read from mark, which the reader adds where"
                " params.marks says what a group may give in place of its figures,"
                " and the source gives none"
            ),
        ),
        (
            _marked(
                params=MARKED,
                columns=MARK
                + '\n[table.columns.count]\ndtype = "i64"\nnulls = ["Nil return"]\n',
            ),
            (
                "source.params: params.marks names Nil return, which a column reads"
                " as null too, so the text would be read two ways"
            ),
        ),
    ],
    ids=["no column of marks", "marks not text", "a column of no marks", "a null"],
)
def test_a_file_in_sections_whose_marks_would_not_be_kept_is_refused(
    tmp_path: Path, text: str, expected: str
) -> None:
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert expected in _problems(path=path)


# A file in sections some of whose keys end with a mark, and the flag the
# table keeps it in
KEY_MARKED = IN_SECTIONS.replace(" }", ', key_marks = "id: *" }')
FLAG = """
[table.columns.id_marked]
dtype = "bool"
source_name = "key_marked"
"""


def test_a_source_of_publications_loads_with_a_keys_mark_and_its_flag(
    tmp_path: Path,
) -> None:
    text = _marked(params=KEY_MARKED, columns=FLAG)
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    declaration = load_declaration(path=path)

    assert declaration.source is not None
    assert declaration.source.params["key_marks"] == "id: *"
    assert declaration.table is not None
    assert declaration.table.source_names()["id_marked"] == "key_marked"


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (
            MINIMAL.replace(TERMS, TERMS + 'params = { key_marks = "id: *" }\n', 1)
            + FLAG,
            (
                "source.params: params.key_marks is read by the config-driven build"
                " of http_publications alone, so a source of no table, of one with a"
                " build of its own, or of another pattern, gives none"
            ),
        ),
        (
            _marked(params=KEY_MARKED.replace("id: *", "id *"), columns=FLAG),
            (
                "source.params: params.key_marks is a key column, a colon, then the"
                " mark its fields may end with, as org_code: *, one column and one"
                " mark"
            ),
        ),
        (
            _marked(params=KEY_MARKED.replace("id: *", "id: A"), columns=FLAG),
            (
                "source.params: params.key_marks gives the mark A, where a mark is"
                " one character that is no letter, digit or space"
            ),
        ),
        (
            _marked(params=KEY_MARKED.replace("id: *", "kind: *"), columns=FLAG),
            (
                "source.params: params.key_marks names kind, which is no column of"
                " text of the table's primary key, whose fields a mark is read off"
            ),
        ),
        (
            _marked(
                params=KEY_MARKED.replace("id: *", "month: *"), columns=FLAG
            ).replace('primary_key = ["id"]', 'primary_key = ["id", "month"]'),
            "source.params: params.key_marks names month, which is no column of text",
        ),
        (
            _marked(params=KEY_MARKED, columns=""),
            (
                "table: params.key_marks keeps the mark in key_marked, true where a"
                " field of id ends with it, so the table declares one bool read from"
                " it by its name alone"
            ),
        ),
        (
            _marked(params=KEY_MARKED, columns=FLAG.replace('"bool"', '"str"')),
            "table: params.key_marks keeps the mark in key_marked",
        ),
        (
            _marked(params=IN_SECTIONS, columns=FLAG),
            (
                "table: id_marked is read from key_marked, which the reader adds"
                " where params.key_marks names a key column and the mark its fields"
                " may end with, and the source gives none"
            ),
        ),
    ],
    ids=[
        "another pattern",
        "no colon",
        "a mark a key could end with",
        "no key column",
        "a key column of no text",
        "no flag",
        "a flag of text",
        "a flag of no mark",
    ],
)
def test_a_keys_mark_that_would_not_be_read_off_and_kept_is_refused(
    tmp_path: Path, text: str, expected: str
) -> None:
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert expected in _problems(path=path)


# A source of publications whose revisions are dated by the headings they are
# linked under, not by their pages
BY_HEADING = 'params = { revisions_dated_by = "heading" }\n'


def _dated_by(*, params: str, fetch: str, url: str) -> str:
    pages = _pages(replace=("pages?parent=7", url))
    text = pages.replace('fetch = "http_file"', f'fetch = "{fetch}"', 1)
    return text.replace(TERMS, TERMS + params, 1) + REVISED_ON


@pytest.mark.parametrize("url", [PARTLY, DATED], ids=["undated", "dated"])
@pytest.mark.parametrize("dating", ["heading", "heading_last_day"])
def test_a_source_of_publications_dated_by_headings_loads(
    tmp_path: Path, url: str, dating: str
) -> None:
    # Its pages need not be asked when they were published, as no revision is
    # dated by it
    params = BY_HEADING.replace('"heading"', f'"{dating}"')
    text = _dated_by(params=params, fetch="http_publications", url=url)
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    declaration = load_declaration(path=path)

    assert declaration.source is not None
    assert declaration.source.params == {"revisions_dated_by": dating}


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        pytest.param(
            _dated_by(params=BY_HEADING, fetch="http_file", url=DATED),
            "source.params: params.revisions_dated_by says how http_publications"
            " dates each revision it keys, so a source of another pattern gives"
            " none",
            id="another pattern",
        ),
        pytest.param(
            _dated_by(
                params='params = { revisions_dated_by = "link" }\n',
                fetch="http_publications",
                url=DATED,
            ),
            "source.params: params.revisions_dated_by is 'link', which is none of"
            " page, heading",
            id="another way",
        ),
        pytest.param(
            _dated_by(
                params='params = { revisions_dated_by = "page" }\n',
                fetch="http_publications",
                url=PARTLY,
            ),
            "keys.listing.url: http_publications keys each revision by when the"
            " page linking to it was published, so the listing asks for each"
            " page's date_gmt",
            id="by pages not asked when published",
        ),
    ],
)
def test_a_source_whose_revisions_could_not_be_dated_as_it_says_is_refused(
    tmp_path: Path, text: str, expected: str
) -> None:
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert expected in _problems(path=path)


# A source of publications that passes over a revision its file cannot be
# read in, by its key and its file's url
PASSED = "2026-Q1-revised-2026-06-01 at https://data.example.org/q4-revised.csv"
PASSED_OVER = f'params = {{ revisions_passed_over = "{PASSED}" }}\n'


def test_a_source_of_publications_passing_over_a_revision_loads(
    tmp_path: Path,
) -> None:
    text = _dated_by(params=PASSED_OVER, fetch="http_publications", url=DATED)
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    declaration = load_declaration(path=path)

    assert declaration.source is not None
    assert declaration.source.params == {"revisions_passed_over": PASSED}


@pytest.mark.parametrize(
    ("fetch", "passed_over", "expected"),
    [
        (
            "http_file",
            PASSED,
            (
                "source.params: params.revisions_passed_over names revisions"
                " http_publications would key, so a source of another pattern"
                " gives none"
            ),
        ),
        (
            "http_publications",
            "2026-Q1 at https://data.example.org/q4.csv",
            (
                "source.params: params.revisions_passed_over names 2026-Q1 at"
                " https://data.example.org/q4.csv, which is no revision's key, as"
                " 2014-Q4-revised-2015-12-04 is, then at and its file's url, and a"
                " period's first file is never passed over"
            ),
        ),
        (
            "http_publications",
            "2026-Q2-revised-2026-13-01 at https://data.example.org/q1-revised.csv",
            (
                "names 2026-Q2-revised-2026-13-01 at"
                " https://data.example.org/q1-revised.csv, which is no revision's key"
            ),
        ),
        (
            "http_publications",
            "2026-Q1-revised-2026-06-01",
            "names 2026-Q1-revised-2026-06-01, which is no revision's key",
        ),
        (
            "http_publications",
            "2026-Q1-revised-2026-06-01 at http://data.example.org/q4-revised.csv",
            (
                "source.params: params.revisions_passed_over names"
                " http://data.example.org/q4-revised.csv as the file of"
                " 2026-Q1-revised-2026-06-01, which is no url of the source's hosts,"
                " data.example.org"
            ),
        ),
        (
            "http_publications",
            "2026-Q1-revised-2026-06-01 at https://other.example.org/q4-revised.csv",
            "which is no url of the source's hosts, data.example.org",
        ),
        (
            "http_publications",
            f"{PASSED}; {PASSED.replace('q4-', 'q4-again-')}",
            (
                "source.params: params.revisions_passed_over names"
                " 2026-Q1-revised-2026-06-01 more than once"
            ),
        ),
        (
            "http_publications",
            f"{PASSED};",
            (
                "source.params: params.revisions_passed_over is each revision the"
                " listing passes over, its key, at, and the url of its file, the"
                " revisions parted by ;, and none of them empty, as a blank field"
                " names no revision"
            ),
        ),
    ],
    ids=[
        "another pattern",
        "a first file",
        "a key of no day",
        "no url",
        "a url not of https",
        "a url of another host",
        "a revision twice",
        "an empty part",
    ],
)
def test_a_source_passing_over_what_is_no_revision_is_refused(
    tmp_path: Path, fetch: str, passed_over: str, expected: str
) -> None:
    params = PASSED_OVER.replace(PASSED, passed_over)
    text = _dated_by(params=params, fetch=fetch, url=DATED)
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert expected in _problems(path=path)


@pytest.mark.parametrize(
    "name",
    [
        "Sales-{financial_year}-%B",
        "Sales {financial_year}: Quarter {financial_quarter}",
        "Sales-Quarter-{financial_quarter}-%Y-1-",
        "Sales of 100%% {financial_year}",
        "Sales %d %B %Y",
    ],
    ids=[
        "a month",
        "a quarter",
        "a quarter of its first year",
        "a percent sign",
        "strftime alone",
    ],
)
def test_a_name_a_listing_can_read_loads(tmp_path: Path, name: str) -> None:
    text = _pages(replace=("Monthly sales %B %Y", name))
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    declaration = load_declaration(path=path)

    assert isinstance(declaration.keys, DiscoveredKeys)
    assert isinstance(declaration.keys.listing, PageListing)
    assert declaration.keys.listing.names == (name,)


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        pytest.param(
            "Sales {financial_year} %d %B",
            "has %d beside {financial_year}, which is read with no strftime code"
            " but a month's, %b, %B, %m",
            id="a day",
        ),
        pytest.param(
            "Sales {financial_year} %B %Y",
            "has %Y beside {financial_year}",
            id="another year",
        ),
        pytest.param(
            "Sales {financial_year}: Quarter {financial_quarter}, %B",
            "has %B beside {financial_quarter}, as a name gives its quarter or its"
            " month, not both",
            id="a quarter and a month",
        ),
        pytest.param(
            "Sales: Quarter {financial_quarter}",
            "has {financial_quarter} without {financial_year}, the year it is a"
            " quarter of, or %Y and no other code, the first of its two",
            id="a quarter without its year",
        ),
        pytest.param(
            "Sales: Quarter {financial_quarter}, %B %Y",
            "has {financial_quarter} without {financial_year}, the year it is a"
            " quarter of, or %Y and no other code",
            id="a quarter of its first year and a month",
        ),
    ],
)
def test_a_name_no_listing_could_read_is_refused_as_it_loads(
    tmp_path: Path, name: str, expected: str
) -> None:
    # A day is checked against the first of the financial year's two years,
    # where January to March are of the second, so 29 February 2024 would not
    # be read in 2023-24
    text = _pages(replace=("Monthly sales %B %Y", name))
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert f"keys.listing.names: {name} {expected}" in _problems(path=path)


def test_a_listing_of_files_of_more_than_one_format_loads(tmp_path: Path) -> None:
    # Kept as written, as fryer.core.link_suffixes reads the parts
    text = _pages(replace=('suffix = ".csv"', 'suffix = ".xlsx; .xls"'))
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    declaration = load_declaration(path=path)

    assert isinstance(declaration.keys, DiscoveredKeys)
    assert isinstance(declaration.keys.listing, PageListing)
    assert declaration.keys.listing.suffix == ".xlsx; .xls"


@pytest.mark.parametrize("suffix", [".xlsx;", "; .xls", ".xlsx;;.xls", ".xlsx;  "])
@pytest.mark.parametrize(
    "listed", [_pages(), newest(name="example.sales")], ids=["pages", "the newest"]
)
def test_a_suffix_with_an_empty_part_is_refused_as_it_loads(
    tmp_path: Path, suffix: str, listed: str
) -> None:
    # Every url ends with the empty text, so it would read every link named so
    assert listed.count('suffix = ".csv"') == 1
    text = listed.replace('suffix = ".csv"', f'suffix = "{suffix}"')
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert f"keys.listing.suffix: {suffix} is how a file's url ends" in _problems(
        path=path
    )


@pytest.mark.parametrize(
    ("replace", "expected"),
    [
        pytest.param(
            ('start = "2025-11"', 'start = "2025"'),
            "listing.start '2025' is not a month key, such as 1995-01",
            id="a start of another step",
        ),
        pytest.param(
            ("https://data.example.org/wp-json", "https://www.example.org/wp-json"),
            "keys.listing.url is on www.example.org, which is not in source.hosts",
            id="pages on an undeclared host",
        ),
        pytest.param(
            ('names = ["Monthly sales %B %Y"]', "names = []"),
            "listing.wordpress_pages.names: Tuple should have at least 1 item",
            id="no names",
        ),
        pytest.param(
            ('suffix = ".csv"', 'suffix = ""'),
            "listing.wordpress_pages.suffix: String should have at least 1 character",
            id="no suffix",
        ),
    ],
)
def test_a_listing_of_pages_must_be_able_to_find_each_keys_file(
    tmp_path: Path, replace: tuple[str, str], expected: str
) -> None:
    path = write_declaration(
        directory=tmp_path, name="example.sales", text=_pages(replace=replace)
    )

    assert expected in _problems(path=path)


@pytest.mark.parametrize(
    ("query", "paged"),
    [
        ("per_page=100", "per_page"),
        ("per_page=", "per_page"),
        ("page=2", "page"),
        ("offset=10&per_page=50", "offset, per_page"),
    ],
    ids=["as many", "blank", "a later page", "an offset"],
)
def test_a_listing_of_pages_whose_url_pages_its_answer_is_refused(
    tmp_path: Path, query: str, paged: str
) -> None:
    # The listing asks for every page at once itself, so an answer of fewer
    # than the most WordPress gives is known to be every page
    text = _pages(replace=("pages?parent=7", f"pages?parent=7&{query}"))
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert (
        f"the url pages its answer with {paged}, which a listing of pages leaves out"
    ) in _problems(path=path)


def test_a_listing_of_pages_with_a_source_url_is_refused(tmp_path: Path) -> None:
    # It would name a second place for each key's file
    text = _pages().replace(
        'fetch = "http_file"\n',
        'fetch = "http_file"\nurl = "https://data.example.org/sales-{key}.csv"\n',
        1,
    )
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert "a listing of pages gives each key its link's url" in _problems(path=path)


def test_a_series_whose_newest_file_is_listed_needs_no_source_url(
    tmp_path: Path,
) -> None:
    text = newest(name="example.sales")
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    declaration = load_declaration(path=path)

    assert declaration.source is not None
    assert declaration.source.url is None
    assert isinstance(declaration.keys, NewestKeys)
    assert isinstance(declaration.keys.listing, NewestListing)
    assert declaration.keys.listing.names == ("Sales to %B %Y",)
    assert declaration.keys.listing.suffix == ".csv"


@pytest.mark.parametrize(
    ("replace", "expected"),
    [
        pytest.param(
            ("https://data.example.org/wp-json", "https://www.example.org/wp-json"),
            "keys.listing.url is on www.example.org, which is not in source.hosts",
            id="pages on an undeclared host",
        ),
        pytest.param(
            ("include=7", "include=7&per_page=10"),
            "the url pages its answer with per_page, which a listing of pages leaves",
            id="pages paged",
        ),
        pytest.param(
            ('names = ["Sales to %B %Y"]', "names = []"),
            "keys.newest.listing.names: Tuple should have at least 1 item",
            id="no names",
        ),
        pytest.param(
            ('suffix = ".csv"', 'suffix = ""'),
            "keys.newest.listing.suffix: String should have at least 1 character",
            id="no suffix",
        ),
        pytest.param(
            ('kind = "wordpress_newest"', 'kind = "wordpress_pages"'),
            "keys.newest.listing.kind: Input should be 'wordpress_newest'",
            id="a listing of keys",
        ),
    ],
)
def test_a_listing_of_the_newest_file_must_be_able_to_find_it(
    tmp_path: Path, replace: tuple[str, str], expected: str
) -> None:
    text = newest(name="example.sales")
    assert replace[0] in text
    path = write_declaration(
        directory=tmp_path, name="example.sales", text=text.replace(*replace, 1)
    )

    assert expected in _problems(path=path)


def test_a_name_the_newest_file_could_not_be_read_by_is_refused_as_it_loads(
    tmp_path: Path,
) -> None:
    # As a listing of pages' names are, as both are read alike
    name = "Sales {financial_year} %d %B"
    text = newest(name="example.sales").replace("Sales to %B %Y", name, 1)
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert f"keys.listing.names: {name} has %d beside {{financial_year}}" in (
        _problems(path=path)
    )


def test_a_workbook_of_a_series_may_be_its_newest_file_too(tmp_path: Path) -> None:
    # Read by http_spreadsheet as a file of text is by http_file, as the
    # listing gives either pattern its key's url alike
    keys = NEWEST.replace('suffix = ".csv"', 'suffix = ".ods"', 1)
    text = SPREADSHEET.replace('kind = "static"\nvalues = ["all"]', keys, 1).replace(
        'url = "https://data.example.org/visits-{key}.ods"\n', "", 1
    )
    path = write_declaration(directory=tmp_path, name="example.visits", text=text)

    declaration = load_declaration(path=path)

    assert declaration.source is not None
    assert declaration.source.fetch == "http_spreadsheet"
    assert isinstance(declaration.keys, NewestKeys)
    assert declaration.keys.listing.suffix == ".ods"


def test_a_listing_of_the_newest_file_with_a_source_url_is_refused(
    tmp_path: Path,
) -> None:
    # It would name a second place for the key's file
    text = newest(name="example.sales").replace(
        'fetch = "http_file"\n',
        'fetch = "http_file"\nurl = "https://data.example.org/sales.csv"\n',
        1,
    )
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert "a listing of pages gives each key its link's url" in _problems(path=path)


@pytest.mark.parametrize(
    ("column", "expected"),
    [
        pytest.param(
            'dtype = "str"\nnulls = ["-1", "-1"]',
            "nulls lists a text more than once",
            id="a text twice",
        ),
        pytest.param(
            'dtype = "str"\nmap = { -1 = "missing", 1 = "one" }\nnulls = ["-1"]',
            "-1 cannot be both null and a code that map labels",
            id="a code made null",
        ),
        pytest.param(
            'dtype = "str"\nnulls = [""]',
            "at least 1 character",
            id="an empty text",
        ),
    ],
)
def test_nulls_are_refused_where_they_mean_nothing_clear(
    tmp_path: Path, column: str, expected: str
) -> None:
    text = MINIMAL.replace('dtype = "str"', column, 1)
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert expected in _problems(path=path)


SHAPE = '[table.columns.outline]\ndtype = "geometry"\n'
# MINIMAL fetched as features, which a geometry column reads the shapes of
FEATURES = MINIMAL.replace('fetch = "http_file"', 'fetch = "arcgis_paged"', 1)


def test_a_table_with_a_shape_loads(tmp_path: Path) -> None:
    text = f"{FEATURES}\n{SHAPE}"

    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.sales", text=text)
    )

    assert declaration.table is not None
    assert declaration.table.columns["outline"].dtype == "geometry"


@pytest.mark.parametrize(
    ("columns", "expected"),
    [
        (
            f'{SHAPE}source_name = "Shape"\n',
            "a geometry column is read from each feature's shape",
        ),
        (
            f'{SHAPE}also_named = ["Shape"]\n',
            "so it has no source_name or also_named",
        ),
        (
            SHAPE + '\n[table.columns.centre]\ndtype = "geometry"\n',
            "a table holds one geometry column at most, not outline, centre",
        ),
    ],
    ids=["a shape with a source name", "a shape also named", "two shapes"],
)
def test_a_shape_is_read_one_way_into_one_column(
    tmp_path: Path, columns: str, expected: str
) -> None:
    path = write_declaration(
        directory=tmp_path, name="example.sales", text=f"{FEATURES}\n{columns}"
    )

    assert expected in _problems(path=path)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (
            FEATURES,
            (
                "table: arcgis_paged fetches features, each with a shape, so the"
                " table needs a geometry column"
            ),
        ),
        (
            f"{MINIMAL}\n{SHAPE}",
            (
                "table.columns: http_file fetches no shapes, so the table can have"
                " no geometry column, as outline is"
            ),
        ),
    ],
    ids=["features without a shape column", "a shape column without features"],
)
def test_a_table_that_does_not_fit_its_fetch_pattern_is_refused(
    tmp_path: Path, text: str, expected: str
) -> None:
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert expected in _problems(path=path)


def test_a_table_its_own_build_makes_may_hold_a_shape_of_any_pattern(
    tmp_path: Path,
) -> None:
    # A build function, not the config-driven build, says how its table is made
    text = MINIMAL.replace(
        "\n[source]", '\nbuild = "fryer.derive.sales:outlines"\n\n[source]', 1
    )

    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="example.sales", text=f"{text}\n{SHAPE}"
        )
    )

    assert declaration.table is not None
    assert declaration.table.shapes() == ["outline"]


# A zip whose members' header row is read as written, not as CSV
UNQUOTED = MINIMAL.replace(
    'fetch = "http_file"\n',
    'fetch = "unquoted_header_zip"\n'
    'params = { member_prefix = "{key}/", member_suffix = ".csv" }\n',
    1,
).replace("[table]\n", "[table]\nheader_row = true\n", 1)


def test_a_zip_whose_header_is_read_as_written_loads(tmp_path: Path) -> None:
    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.sales", text=UNQUOTED)
    )

    assert declaration.table is not None
    assert declaration.table.header_row


@pytest.mark.parametrize(
    ("old", "new"),
    [
        pytest.param("header_row = true\n", "", id="no header row"),
        pytest.param(
            "header_row = true\n",
            "header_row = true\nquotes_empty_fields = true\n",
            id="quoted empty fields",
        ),
    ],
)
def test_a_zip_whose_header_is_read_as_written_needs_one_and_unquoted_empties(
    tmp_path: Path, old: str, new: str
) -> None:
    assert old in UNQUOTED
    text = UNQUOTED.replace(old, new, 1)
    path = write_declaration(directory=tmp_path, name="example.sales", text=text)

    assert (
        "table: unquoted_header_zip reads a header row as written, and fields that"
        " leave an empty one unquoted, so header_row is true and"
        " quotes_empty_fields false"
    ) in _problems(path=path)


def test_a_table_on_a_sheet_loads(tmp_path: Path) -> None:
    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="example.visits", text=SPREADSHEET
        )
    )

    assert declaration.source is not None
    assert declaration.source.params["header"] == "A4"


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        pytest.param(
            'sheet = "Table_1"\n',
            "",
            (
                "source.params: http_spreadsheet needs params.sheet and"
                " params.header: the sheet a key's table is on"
            ),
            id="no sheet",
        ),
        pytest.param(
            'header = "A4"\n',
            'header = "A0"\n',
            "source.params: 'A0' is not a cell",
            id="a header that is no cell",
        ),
        pytest.param(
            'header = "A4"\n',
            'header = "A4"\nfirst_row = 5\n',
            "source.params: params.first_row is the number of the row",
            id="a first row that passes no row over",
        ),
        pytest.param(
            'header = "A4"\n',
            'header = "A4"\nunits_row = "(£)"\n',
            "source.params: params.units_row is true or false",
            id="a row of units that is no flag",
        ),
        pytest.param(
            "header_row = true\n",
            "",
            "table: http_spreadsheet reads a table by the names in its header",
            id="no header row",
        ),
        pytest.param(
            "header_row = true\n",
            "header_row = true\nquotes_empty_fields = true\n",
            "table: http_spreadsheet reads a table by the names in its header",
            id="quoted empty fields",
        ),
    ],
)
def test_a_table_on_a_sheet_needs_its_layout(
    tmp_path: Path, old: str, new: str, expected: str
) -> None:
    # Refused as it loads, not when it builds after its fetch has run
    assert old in SPREADSHEET
    text = SPREADSHEET.replace(old, new, 1)
    path = write_declaration(directory=tmp_path, name="example.visits", text=text)

    assert expected in _problems(path=path)


# The first row of SPREADSHEET's table, were a row of totals and a blank row
# below its header
FIRST_ROW = 7


def test_a_table_whose_totals_a_blank_row_parts_from_its_rows_loads(
    tmp_path: Path,
) -> None:
    text = SPREADSHEET.replace(
        'header = "A4"\n', f'header = "A4"\nfirst_row = {FIRST_ROW}\n', 1
    )

    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.visits", text=text)
    )

    assert declaration.source is not None
    assert declaration.source.params["first_row"] == FIRST_ROW


def test_a_table_headed_over_a_row_of_units_loads(tmp_path: Path) -> None:
    header = 'header = "A4"\n'
    text = SPREADSHEET.replace(header, f"{header}units_row = true\n", 1)

    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.visits", text=text)
    )

    assert declaration.source is not None
    assert declaration.source.params["units_row"] is True


def test_a_table_of_period_columns_loads(tmp_path: Path) -> None:
    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="example.homes", text=WIDE_SPREADSHEET
        )
    )

    assert declaration.source is not None
    assert declaration.source.params["period_columns"] is True


def test_a_table_of_period_columns_whose_source_says_their_unit_loads(
    tmp_path: Path,
) -> None:
    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="example.homes", text=UNIT_SPREADSHEET
        )
    )

    assert declaration.source is not None
    assert declaration.source.params["period_unit"] == HOMES_UNIT


UNIT_PARAM = f'period_unit = "{HOMES_UNIT}"\n'


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        pytest.param(
            UNIT_PARAM,
            "period_unit = 1\n",
            "source.params: params.period_unit is text: the unit the table's figures"
            " are in",
            id="no text",
        ),
        pytest.param(
            UNIT_PARAM,
            f'period_unit = "{HOMES_UNIT} "\n',
            "source.params: params.period_unit has no space at either end",
            id="a space after it",
        ),
        pytest.param(
            "period_columns = true\n",
            "",
            "source.params: params.period_unit is the unit each period's header cell"
            " gives after it, which a table of period columns alone has, so a"
            " source gives it only with params.period_columns",
            id="no period columns",
        ),
    ],
)
def test_a_unit_is_given_as_text_for_a_table_of_period_columns(
    tmp_path: Path, old: str, new: str, expected: str
) -> None:
    # Refused as it loads, so a unit is not left unread
    assert old in UNIT_SPREADSHEET
    text = UNIT_SPREADSHEET.replace(old, new, 1)
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert expected in _problems(path=path)


# The period and the value as WIDE_SPREADSHEET declares them, each read by its
# own name alone, as the reader adds them
DECLARED_PERIOD = '[table.columns.period]\ndtype = "i64"\n'
DECLARED_VALUE = '[table.columns.value]\ndtype = "i64"\n'
DECLARE_BOTH = (
    "table: params.period_columns reads each period's column as rows of period and"
    " value, so the table declares both, each read by its own name alone"
)


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        pytest.param(
            "period_columns = true\n",
            'period_columns = "true"\n',
            "source.params: params.period_columns is true or false",
            id="not a flag",
        ),
        pytest.param(
            DECLARED_VALUE,
            '[table.columns.homes]\ndtype = "i64"\n',
            DECLARE_BOTH,
            id="no value",
        ),
        pytest.param(
            DECLARED_PERIOD,
            f'{DECLARED_PERIOD}source_name = "Year"\n',
            DECLARE_BOTH,
            id="another name",
        ),
        pytest.param(
            DECLARED_VALUE,
            f'{DECLARED_VALUE}also_named = ["Homes"]\n',
            DECLARE_BOTH,
            id="two names",
        ),
    ],
)
def test_a_table_of_period_columns_declares_its_period_and_value(
    tmp_path: Path, old: str, new: str, expected: str
) -> None:
    assert old in WIDE_SPREADSHEET
    text = WIDE_SPREADSHEET.replace(old, new, 1)
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert expected in _problems(path=path)


@pytest.mark.parametrize(
    "text",
    [
        pytest.param(PERIOD_SPREADSHEET, id="noted"),
        pytest.param(CAPITALS_SPREADSHEET, id="in capitals"),
    ],
)
def test_a_table_whose_cells_of_a_column_are_periods_loads(
    tmp_path: Path, text: str
) -> None:
    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.prices", text=text)
    )

    assert declaration.source is not None
    assert declaration.source.params["period_cells"] == "month"


PERIODS = 'period_cells = "month"\n'


@pytest.mark.parametrize(
    ("new", "expected"),
    [
        pytest.param(
            'period_cells = "months"\n',
            "source.params: params.period_cells names months, which the table does"
            " not declare",
            id="undeclared",
        ),
        pytest.param(
            "period_cells = 1\n",
            "source.params: params.period_cells is text: the name of the column",
            id="no text",
        ),
        pytest.param(
            f'{PERIODS}title = ""\n',
            "source.params: params.title is text: how the sheet's title reads",
            id="an empty title",
        ),
        pytest.param(
            f'{PERIODS}title = "... by area"\n',
            "source.params: params.title starts with how the sheet's title starts",
            id="a title of a gap first",
        ),
        pytest.param(
            f"{PERIODS}footer = false\n",
            "source.params: params.footer is text: how the line right below the"
            " table's rows starts",
            id="a footer of no text",
        ),
    ],
)
def test_a_column_whose_cells_are_periods_is_one_the_table_declares(
    tmp_path: Path, new: str, expected: str
) -> None:
    # Refused as it loads, so a column misnamed is not read as it is written
    assert PERIODS in PERIOD_SPREADSHEET
    text = PERIOD_SPREADSHEET.replace('title = "Synthetic prices, by area"\n', "", 1)
    text = text.replace(PERIODS, new, 1)
    path = write_declaration(directory=tmp_path, name="example.prices", text=text)

    assert expected in _problems(path=path)


def test_a_table_whose_cells_of_a_column_are_three_months_running_loads(
    tmp_path: Path,
) -> None:
    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="example.prices", text=ROLLING_SPREADSHEET
        )
    )

    assert declaration.source is not None
    assert declaration.source.params["rolling_periods"] == "period"


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        pytest.param(
            ROLLING,
            'rolling_periods = "periods"',
            "source.params: params.rolling_periods names periods, which the table"
            " does not declare",
            id="undeclared",
        ),
        pytest.param(
            ROLLING,
            "rolling_periods = 3",
            "source.params: params.rolling_periods is text: the name of the column",
            id="no text",
        ),
        pytest.param(
            ROLLING,
            f'{ROLLING}\nperiod_cells = "period"',
            "source.params: params.period_cells and params.rolling_periods both"
            " name period, whose cells would be read as periods of two kinds",
            id="periods of another kind too",
        ),
        pytest.param(
            'dtype = "str"\nsource_name = "Dataset identifier code"',
            'dtype = "date"\nsource_name = "Dataset identifier code"',
            "table: params.rolling_periods keeps each cell of period as the sheet"
            " writes it, a period of three months running, which no time_format"
            ' reads, so the table declares it as dtype = "str"',
            id="a date",
        ),
    ],
)
def test_a_column_of_three_months_running_is_text_the_table_declares(
    tmp_path: Path, old: str, new: str, expected: str
) -> None:
    # Refused as it loads, so a column misnamed is not read as it is written,
    # nor one of them read as a period no time_format reads
    assert old in ROLLING_SPREADSHEET
    text = ROLLING_SPREADSHEET.replace(old, new, 1)
    path = write_declaration(directory=tmp_path, name="example.prices", text=text)

    assert expected in _problems(path=path)


def test_a_column_of_three_months_running_that_a_reader_adds_is_refused(
    tmp_path: Path,
) -> None:
    # A table of period columns gains its period once the sheet's own rows
    # are read, so none of its cells would be read as one
    old = "period_columns = true\n"
    assert old in WIDE_SPREADSHEET
    text = WIDE_SPREADSHEET.replace(old, f'{old}rolling_periods = "period"\n', 1)
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert (
        "source.params: params.rolling_periods names period, which"
        " params.period_columns adds once the sheet's own rows are read, so none"
        " of its cells would be read as a period"
    ) in _problems(path=path)


def test_a_table_whose_cells_of_a_column_are_quarters_loads(tmp_path: Path) -> None:
    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="example.prices", text=QUARTER_SPREADSHEET
        )
    )

    assert declaration.source is not None
    params = declaration.source.params
    assert (params["quarter_cells"], params["quarters_from"]) == ("quarter", 1998)


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        pytest.param(
            QUARTERS,
            'quarter_cells = "quarters"\nquarters_from = 1998',
            "source.params: params.quarter_cells names quarters, which the table"
            " does not declare",
            id="undeclared",
        ),
        pytest.param(
            QUARTERS,
            'quarter_cells = "quarter"',
            "source.params: params.quarter_cells and params.quarters_from are given"
            " together",
            id="no first year",
        ),
        pytest.param(
            QUARTERS,
            f'{QUARTERS}\nperiod_cells = "quarter"',
            "source.params: params.quarter_cells names quarter, which"
            " params.period_cells or params.rolling_periods names too, whose cells"
            " would be read as periods of two kinds",
            id="periods of another kind too",
        ),
        pytest.param(
            QUARTER_COLUMN,
            QUARTER_COLUMN.replace('"%b %Y"', '"%b %y"'),
            "table: params.quarter_cells writes each cell of quarter as its"
            " quarter's last month and its year in full, as %b %Y writes them, so"
            ' the table declares it as dtype = "date" and time_format = "%b %Y" in'
            " every key",
            id="two digits",
        ),
        pytest.param(
            QUARTER_COLUMN,
            '[table.columns.quarter]\ndtype = "str"\n',
            'so the table declares it as dtype = "date"',
            id="text",
        ),
        pytest.param(
            QUARTER_COLUMN,
            f'{QUARTER_COLUMN}time_format_in = {{ all = "%Y %b" }}\n',
            'so the table declares it as dtype = "date"',
            id="another format in a key",
        ),
        pytest.param(
            '[table.columns.marked_revised]\ndtype = "bool"',
            '[table.columns.marked_revised]\ndtype = "str"',
            "table: params.quarter_cells adds marked_revised, true for each figure"
            " of a period whose cell or header gives its mark",
            id="a mark's column of text",
        ),
        pytest.param(
            'unheaded_columns = "A: quarter"',
            'unheaded_columns = "A: quarters"',
            "source.params: params.unheaded_columns reads a column by the name"
            " quarters, which the table reads no column by, so it would be passed"
            " over unseen",
            id="an unheaded column the table does not read",
        ),
        pytest.param(
            'blank_columns = "B"',
            'blank_columns = "B; B"',
            "source.params: params.unheaded_columns and params.blank_columns give"
            " column B more than once",
            id="a blank column given twice",
        ),
    ],
)
def test_a_column_of_quarters_is_of_dates_the_table_declares(
    tmp_path: Path, old: str, new: str, expected: str
) -> None:
    # Refused as it loads, so a column misnamed is not read as it is written,
    # nor one of them read as a period of two kinds, nor cast by another format
    assert old in QUARTER_SPREADSHEET
    text = QUARTER_SPREADSHEET.replace(old, new, 1)
    path = write_declaration(directory=tmp_path, name="example.prices", text=text)

    assert expected in _problems(path=path)


def test_a_column_of_quarters_that_a_reader_adds_is_refused(tmp_path: Path) -> None:
    # A table of period columns gains its period once the sheet's own rows
    # are read, so none of its cells would be read as one
    old = "period_columns = true\n"
    assert old in WIDE_SPREADSHEET
    text = WIDE_SPREADSHEET.replace(
        old, f'{old}quarter_cells = "period"\nquarters_from = 1998\n', 1
    )
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert (
        "source.params: params.quarter_cells names period, which"
        " params.period_columns adds once the sheet's own rows are read, so none"
        " of its cells would be read as a quarter"
    ) in _problems(path=path)


def test_a_table_that_counts_its_rows_with_no_key_loads(tmp_path: Path) -> None:
    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="example.visits", text=KEYLESS_SPREADSHEET
        )
    )

    assert declaration.source is not None
    assert declaration.source.params["keyless_rows"] == KEYLESS


def test_a_count_of_rows_with_no_key_of_no_whole_number_is_refused(
    tmp_path: Path,
) -> None:
    # As it loads, before anything is fetched
    old = f"keyless_rows = {KEYLESS}\n"
    assert old in KEYLESS_SPREADSHEET
    text = KEYLESS_SPREADSHEET.replace(old, "keyless_rows = 0\n", 1)
    path = write_declaration(directory=tmp_path, name="example.visits", text=text)

    assert (
        "source.params: params.keyless_rows is how many rows of the table have an"
        " empty cell in their key and carry nothing"
    ) in _problems(path=path)


@pytest.mark.parametrize(
    ("given", "param"),
    [
        pytest.param(f"keyless_rows = {KEYLESS}", "keyless_rows", id="a count"),
        pytest.param("figure_commas = true", "figure_commas", id="commas"),
        pytest.param("revision_marks = true", "revision_marks", id="marks"),
        # Refused unread, before it would be checked as true or false
        pytest.param('figure_commas = "yes"', "figure_commas", id="no flag"),
    ],
)
@pytest.mark.parametrize(
    ("old", "new"),
    [
        pytest.param(
            'attribution = "Synthetic"\n',
            'attribution = "Synthetic"\nbuild = "fryer.derive.visits:built"\n',
            id="a build of its own",
        ),
        pytest.param(
            'fetch = "http_spreadsheet"\n', 'fetch = "http_file"\n', id="no workbook"
        ),
        pytest.param(SPREADSHEET[SPREADSHEET.index("[table]") :], "", id="no table"),
    ],
)
def test_a_param_only_the_config_driven_build_reads_is_refused_where_none_does(
    tmp_path: Path, given: str, param: str, old: str, new: str
) -> None:
    # Only the config-driven build of a workbook's table counts rows with no
    # key and reads figures written as text, so a param of either would
    # otherwise be left unread, and every row, comma and mark kept unseen
    header = 'header = "A4"\n'
    assert header in SPREADSHEET
    assert old in SPREADSHEET
    given_so = SPREADSHEET.replace(header, f"{header}{given}\n", 1)
    text = given_so.replace(old, new, 1)
    path = write_declaration(directory=tmp_path, name="example.visits", text=text)

    assert (
        f"source.params: params.{param} is read by the config-driven build of a"
        " workbook's table alone, so a source of no table, of one with a build of"
        " its own, or of no workbook, gives none"
    ) in _problems(path=path)


def test_a_count_of_rows_with_no_key_beside_period_columns_is_refused(
    tmp_path: Path,
) -> None:
    # Which read each of the sheet's rows as a row for each period, so the
    # count would not be of the sheet's rows
    old = "period_columns = true\n"
    assert old in WIDE_SPREADSHEET
    text = WIDE_SPREADSHEET.replace(old, f"{old}keyless_rows = {KEYLESS}\n", 1)
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert (
        "source.params: params.keyless_rows counts the sheet's own rows, which"
        " params.period_columns reads as a row for each id and period, so a source"
        " gives one or the other"
    ) in _problems(path=path)


def test_a_table_of_period_columns_that_counts_its_subtotals_loads(
    tmp_path: Path,
) -> None:
    # As the subtotals are counted among the sheet's own rows, before any is
    # read as a row for each period
    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="example.homes", text=SUBTOTALS_SPREADSHEET
        )
    )

    assert declaration.source is not None
    assert declaration.source.params["keyless_subtotals"] == SUBTOTALS


def test_a_count_of_subtotals_of_no_whole_number_is_refused(tmp_path: Path) -> None:
    # As it loads, before anything is fetched
    old = f"keyless_subtotals = {SUBTOTALS}\n"
    assert old in SUBTOTALS_SPREADSHEET
    text = SUBTOTALS_SPREADSHEET.replace(old, 'keyless_subtotals = "4"\n', 1)
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert (
        "source.params: params.keyless_subtotals is how many rows of the table have"
        " an empty cell in their key and are subtotals of others"
    ) in _problems(path=path)


def test_a_count_of_subtotals_that_no_build_reads_is_refused(tmp_path: Path) -> None:
    # As a count of rows that carry nothing is, by the same check
    old = 'fetch = "http_spreadsheet"\n'
    assert old in SUBTOTALS_SPREADSHEET
    text = SUBTOTALS_SPREADSHEET.replace(old, 'fetch = "http_file"\n', 1)
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert (
        "source.params: params.keyless_subtotals is read by the config-driven build"
        " of a workbook's table alone, so a source of no table, of one with a build"
        " of its own, or of no workbook, gives none"
    ) in _problems(path=path)


def test_a_count_of_subtotals_beside_one_of_rows_that_carry_nothing_is_refused(
    tmp_path: Path,
) -> None:
    # As every row with no key is passed over as a subtotal, so none would be
    # left for the other count
    old = f"keyless_rows = {KEYLESS}\n"
    assert old in KEYLESS_SPREADSHEET
    text = KEYLESS_SPREADSHEET.replace(
        old, f"{old}keyless_subtotals = {SUBTOTALS}\n", 1
    )
    path = write_declaration(directory=tmp_path, name="example.visits", text=text)

    assert (
        "source.params: params.keyless_subtotals passes over every row with an"
        " empty cell in its key, those params.keyless_rows counts among them, so a"
        " source gives one or the other"
    ) in _problems(path=path)


@pytest.mark.parametrize(
    ("declared", "column", "adding"),
    [
        pytest.param(WIDE_SPREADSHEET, "period", "period_columns", id="period"),
        pytest.param(WIDE_SPREADSHEET, "value", "period_columns", id="value"),
        pytest.param(MARKED_SPREADSHEET, "marked_revised", "period_columns", id="mark"),
        pytest.param(
            FLAGGED_SPREADSHEET,
            "marked_provisional",
            "period_columns",
            id="provisional",
        ),
        pytest.param(MONTHS_SPREADSHEET, "period_month", "month_periods", id="month"),
        pytest.param(MONTHS_SPREADSHEET, "month_named", "month_periods", id="its kind"),
    ],
)
def test_a_column_of_periods_that_a_reader_adds_is_refused(
    tmp_path: Path, declared: str, column: str, adding: str
) -> None:
    # It is added once the sheet's own rows are read, so none of its cells
    # would be read as a period
    old = "period_columns = true\n"
    assert old in declared
    text = declared.replace(old, f'{old}period_cells = "{column}"\n', 1)
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert (
        f"source.params: params.period_cells names {column}, which"
        f" params.{adding} adds once the sheet's own rows are read, so none of"
        " its cells would be read as a period"
    ) in _problems(path=path)


def test_an_id_column_of_periods_of_a_table_of_period_columns_loads(
    tmp_path: Path,
) -> None:
    # The sheet holds it, so its cells are read as periods
    old = "period_columns = true\n"
    text = WIDE_SPREADSHEET.replace(old, f'{old}period_cells = "notes"\n', 1)

    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.homes", text=text)
    )

    assert declaration.source is not None
    assert declaration.source.params["period_cells"] == "notes"


def test_a_table_whose_figures_are_written_as_text_loads(tmp_path: Path) -> None:
    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="example.homes", text=MARKED_SPREADSHEET
        )
    )

    assert declaration.source is not None
    assert declaration.source.params["figure_commas"] is True
    assert declaration.source.params["revision_marks"] is True


@pytest.mark.parametrize("param", ["figure_commas", "revision_marks"])
def test_how_figures_are_written_is_refused_unless_a_flag(
    tmp_path: Path, param: str
) -> None:
    # As it loads, before anything is fetched
    old = f"{param} = true\n"
    assert old in MARKED_SPREADSHEET
    text = MARKED_SPREADSHEET.replace(old, f'{param} = "yes"\n', 1)
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert f"source.params: params.{param} is true or false" in _problems(path=path)


def test_revision_marks_of_a_table_not_of_period_columns_are_refused(
    tmp_path: Path,
) -> None:
    # Whose rows may hold several figures, which one flag could not tell apart
    old = 'header = "A4"\n'
    assert old in SPREADSHEET
    text = SPREADSHEET.replace(old, f"{old}revision_marks = true\n", 1) + MARKED_FLAG
    path = write_declaration(directory=tmp_path, name="example.visits", text=text)

    assert (
        "source.params: params.revision_marks keeps a revision's mark beside the"
        " value a table of period columns reads each period's cell into, one figure"
        " a row, so a source gives it only with params.period_columns"
    ) in _problems(path=path)


@pytest.mark.parametrize(
    ("old", "new"),
    [
        pytest.param(MARKED_FLAG, "", id="not declared"),
        pytest.param(
            MARKED_FLAG, MARKED_FLAG.replace('"bool"', '"str"'), id="not a bool"
        ),
        pytest.param(
            MARKED_FLAG,
            f'{MARKED_FLAG}source_name = "Revised"\n',
            id="read from a header cell",
        ),
        pytest.param(
            MARKED_FLAG,
            f'{MARKED_FLAG}also_named = ["Revised"]\n',
            id="read from either",
        ),
    ],
)
def test_revision_marks_need_their_flag_declared_beside_the_value(
    tmp_path: Path, old: str, new: str
) -> None:
    # The reader adds it under its own name, so no header cell is read into it
    assert old in MARKED_SPREADSHEET
    text = MARKED_SPREADSHEET.replace(old, new, 1)
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert (
        "table: params.revision_marks adds marked_revised beside value, true where"
        " a period's cell marks its figure revised, so the table declares it, a"
        " bool read by its own name alone"
    ) in _problems(path=path)


def test_a_table_that_says_how_the_columns_after_its_periods_start_loads(
    tmp_path: Path,
) -> None:
    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="example.homes", text=AFTER_SPREADSHEET
        )
    )

    assert declaration.source is not None
    assert declaration.source.params["after_periods"] == AFTER


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        pytest.param(
            "period_columns = true\n",
            "",
            "source.params: params.after_periods says where the periods of a table"
            " of period columns end, so is given only beside params.period_columns"
            " = true",
            id="periods not columns",
        ),
        pytest.param(
            f'after_periods = "{AFTER}"\n',
            'after_periods = ["Change", "Percentage change"]\n',
            "source.params.after_periods.str: Input should be a valid string",
            id="a list, which no param is",
        ),
        pytest.param(
            f'after_periods = "{AFTER}"\n',
            'after_periods = "Change;"\n',
            "source.params: params.after_periods is how each column after the"
            " periods starts, the starts parted by ;, and none of them empty",
            id="an empty start",
        ),
    ],
)
def test_starts_of_the_columns_after_the_periods_are_checked_as_they_load(
    tmp_path: Path, old: str, new: str, expected: str
) -> None:
    # Before anything is fetched, as each layout parameter is
    assert old in AFTER_SPREADSHEET
    text = AFTER_SPREADSHEET.replace(old, new, 1)
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert expected in _problems(path=path)


def test_a_table_that_says_how_the_columns_before_its_periods_read_loads(
    tmp_path: Path,
) -> None:
    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="example.homes", text=BEFORE_SPREADSHEET
        )
    )

    assert declaration.source is not None
    assert declaration.source.params["before_periods"] == BEFORE


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        pytest.param(
            "period_columns = true\n",
            "",
            "source.params: params.before_periods says where the periods of a"
            " table of period columns start, so is given only beside"
            " params.period_columns = true",
            id="periods not columns",
        ),
        pytest.param(
            f'before_periods = "{BEFORE}"\n',
            'before_periods = ["... emphasised", "Share of all homes"]\n',
            "source.params.before_periods.str: Input should be a valid string",
            id="a list, which no param is",
        ),
        pytest.param(
            f'before_periods = "{BEFORE}"\n',
            'before_periods = "... emphasised;"\n',
            "source.params: params.before_periods is how each column before the"
            " periods reads, as a title does, around each ..., parted by ;, and"
            " none of them empty",
            id="an empty part",
        ),
        pytest.param(
            f'before_periods = "{BEFORE}"\n',
            'before_periods = "... ; Share of all homes"\n',
            "source.params: params.before_periods gives a part with no letter"
            " outside its ...",
            id="a gap alone",
        ),
    ],
)
def test_parts_of_the_columns_before_the_periods_are_checked_as_they_load(
    tmp_path: Path, old: str, new: str, expected: str
) -> None:
    # Before anything is fetched, as each layout parameter is
    assert old in BEFORE_SPREADSHEET
    text = BEFORE_SPREADSHEET.replace(old, new, 1)
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert expected in _problems(path=path)


def test_a_table_that_says_which_rows_another_declaration_reads_loads(
    tmp_path: Path,
) -> None:
    # As each of two declarations of one sheet maps the labels it reads, and
    # passes over those the other maps
    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="example.homes", text=ELSEWHERE_SPREADSHEET
        )
    )

    assert declaration.source is not None
    assert declaration.source.params["rows_elsewhere"] == ELSEWHERE


# The area's map, reading one of the areas the source says another
# declaration reads
MAPPED_AREA = (
    ELSEWHERE_MAP,
    'map = { "Fixtureland" = "Fixtureland", "Fixture Vale" = "Fixture Vale" }\n',
)


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        pytest.param(
            'rows_elsewhere_by = "area_name"\n',
            'rows_elsewhere_by = "area"\n',
            "source.params: params.rows_elsewhere_by names area, which the table"
            " does not declare",
            id="a column not declared",
        ),
        pytest.param(
            'rows_elsewhere_by = "area_name"\n',
            'rows_elsewhere_by = "period"\n',
            "source.params: params.rows_elsewhere_by names period, which"
            " params.period_columns adds once the sheet's own rows are read, so it"
            " tells none of them",
            id="a column the reader adds",
        ),
        pytest.param(
            *MAPPED_AREA,
            "source.params: params.rows_elsewhere names Fixture Vale, which the map"
            " of area_name reads, so its rows are this table's, not another"
            " declaration's",
            id="a label the map reads",
        ),
        pytest.param(
            ELSEWHERE_MAP,
            "",
            "source.params: params.rows_elsewhere_by names area_name, which has no"
            " map of the labels the table reads, so a row of a label a release adds"
            " would be read unseen rather than fail the build",
            id="a column of no map",
        ),
        pytest.param(
            'rows_elsewhere_by = "area_name"\n',
            "",
            "source.params: params.rows_elsewhere and params.rows_elsewhere_by are"
            " given together",
            id="labels without their column",
        ),
        pytest.param(
            'fetch = "http_spreadsheet"\n',
            'fetch = "http_file"\n',
            "source.params: params.rows_elsewhere is read by the config-driven build"
            " of a workbook's table alone, so a source of no table, of one with a"
            " build of its own, or of no workbook, gives none",
            id="no build reads them",
        ),
    ],
)
def test_the_rows_another_declaration_reads_are_checked_as_they_load(
    tmp_path: Path, old: str, new: str, expected: str
) -> None:
    # Before anything is fetched, as each layout parameter is
    assert old in ELSEWHERE_SPREADSHEET
    text = ELSEWHERE_SPREADSHEET.replace(old, new, 1)
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert expected in _problems(path=path)


def test_the_flag_of_a_revisions_mark_tells_no_rows_another_declaration_reads(
    tmp_path: Path,
) -> None:
    # As the reader adds it once the sheet's own rows are read, as it does the
    # period and the value
    old = "revision_marks = true\n"
    assert old in MARKED_SPREADSHEET
    text = MARKED_SPREADSHEET.replace(
        old,
        f'{old}rows_elsewhere_by = "marked_revised"\nrows_elsewhere = "true"\n',
        1,
    )
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert (
        "source.params: params.rows_elsewhere_by names marked_revised, which"
        " params.period_columns adds once the sheet's own rows are read, so it"
        " tells none of them"
    ) in _problems(path=path)


# A table that keeps its periods' marks, revised and provisional, the name it
# is declared by and the param whose reader reads its periods
FLAGGED = [
    pytest.param(
        FLAGGED_SPREADSHEET, "example.homes", "period_columns", id="period columns"
    ),
    pytest.param(
        FLAGGED_PERIOD_SPREADSHEET, "example.prices", "period_cells", id="period cells"
    ),
]


@pytest.mark.parametrize(("declared", "name", "reading"), FLAGGED)
def test_the_column_of_a_periods_mark_tells_no_rows_another_declaration_reads(
    tmp_path: Path, declared: str, name: str, reading: str
) -> None:
    # As the reader of the table's periods adds it once the sheet's own rows
    # are read, where the table declares it
    old = 'header = "A'
    assert old in declared
    text = declared.replace(
        old,
        f'rows_elsewhere_by = "marked_provisional"\nrows_elsewhere = "true"\n{old}',
        1,
    )
    path = write_declaration(directory=tmp_path, name=name, text=text)

    assert (
        "source.params: params.rows_elsewhere_by names marked_provisional, which"
        f" params.{reading} adds once the sheet's own rows are read, so it tells"
        " none of them"
    ) in _problems(path=path)


@pytest.mark.parametrize(("declared", "name", "reading"), FLAGGED)
def test_a_table_that_keeps_its_periods_marks_loads(
    tmp_path: Path, declared: str, name: str, reading: str
) -> None:
    # Whether or not its source says its figures may carry the revision's mark
    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name=name, text=declared)
    )

    assert declaration.source is not None
    assert reading in declaration.source.params
    assert declaration.table is not None
    assert declaration.table.columns["marked_revised"].dtype == "bool"
    assert declaration.table.columns["marked_provisional"].dtype == "bool"


@pytest.mark.parametrize(("declared", "name", "reading"), FLAGGED)
@pytest.mark.parametrize(
    "new",
    [
        pytest.param(PROVISIONAL_FLAG.replace('"bool"', '"str"'), id="not a bool"),
        pytest.param(
            f'{PROVISIONAL_FLAG}source_name = "Provisional"\n',
            id="read from a header cell",
        ),
        pytest.param(
            f'{PROVISIONAL_FLAG}also_named = ["Provisional"]\n', id="read from either"
        ),
    ],
)
def test_the_column_of_a_periods_mark_declared_otherwise_than_added_is_refused(
    tmp_path: Path, declared: str, name: str, reading: str, new: str
) -> None:
    # The reader adds it under its own name, so no header cell is read into it
    assert PROVISIONAL_FLAG in declared
    text = declared.replace(PROVISIONAL_FLAG, new, 1)
    path = write_declaration(directory=tmp_path, name=name, text=text)

    assert (
        f"table: params.{reading} adds marked_provisional, true for each figure of"
        " a period whose cell or header gives its mark where the table declares"
        " it, so the table declares it a bool read by its own name alone"
    ) in _problems(path=path)


def test_a_table_of_period_columns_and_cells_that_keeps_a_periods_mark_is_refused(
    tmp_path: Path,
) -> None:
    # Each figure has two periods, its column's and its row's, either of which
    # may be marked, which one column could not tell apart
    old = "period_columns = true\n"
    text = FLAGGED_SPREADSHEET.replace(old, f'{old}period_cells = "notes"\n', 1)
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert (
        "table: params.period_columns and params.period_cells give each figure two"
        " periods, its column's and its row's, either of which may be marked, so"
        " the table keeps no period's mark, as marked_revised would, until one"
        " needs it"
    ) in _problems(path=path)


# A column of quarters among a table of period columns' ids, read from its
# own header cell
QUARTERS_BY_AREA = """
[table.columns.quarter]
dtype = "date"
source_name = "Quarter"
time_format = "%b %Y"
"""


@pytest.mark.parametrize(
    ("name", "text", "other"),
    [
        pytest.param(
            "example.homes",
            FLAGGED_SPREADSHEET.replace(
                "period_columns = true\n", f"period_columns = true\n{QUARTERS}\n", 1
            )
            + QUARTERS_BY_AREA,
            "period_columns",
            id="period columns",
        ),
        pytest.param(
            "example.prices",
            QUARTER_SPREADSHEET.replace(
                QUARTERS, f'{QUARTERS}\nperiod_cells = "price"', 1
            ),
            "period_cells",
            id="a column of periods",
        ),
    ],
)
def test_a_table_of_quarters_and_other_periods_that_keeps_a_mark_is_refused(
    tmp_path: Path, name: str, text: str, other: str
) -> None:
    # As a table of period columns and cells is, as each figure has two
    # periods, either of which may be marked, which one column could not tell
    # apart
    path = write_declaration(directory=tmp_path, name=name, text=text)

    assert (
        f"table: params.{other} and params.quarter_cells give each figure two"
        " periods, either of which may be marked, so the table keeps no period's"
        " mark, as marked_revised would, until one needs it"
    ) in _problems(path=path)


def test_a_column_of_periods_named_as_the_column_of_a_mark_is_refused(
    tmp_path: Path,
) -> None:
    # Its reader adds the column beside the periods it reads
    old = 'period_cells = "month"'
    assert old in FLAGGED_PERIOD_SPREADSHEET
    text = FLAGGED_PERIOD_SPREADSHEET.replace(old, 'period_cells = "marked_revised"', 1)
    path = write_declaration(directory=tmp_path, name="example.prices", text=text)

    assert (
        "source.params: params.period_cells names marked_revised, which"
        " params.period_cells adds once the sheet's own rows are read, so none of"
        " its cells would be read as a period"
    ) in _problems(path=path)


def test_a_table_that_keeps_its_part_years_loads(tmp_path: Path) -> None:
    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="example.homes", text=PART_YEARS_SPREADSHEET
        )
    )

    assert declaration.table is not None
    assert declaration.table.columns["part_year"].dtype == "bool"
    assert declaration.table.columns["last_quarter"].dtype == "i64"


PART_YEARS_DECLARED = (
    "table: params.period_columns reads a period whose header says it covers part"
    " of its year only, as 2026 (Q1 - Q3 only), as its year, adding part_year,"
    " true where it does, and last_quarter, the last quarter it covers, where the"
    " table declares either, so the table declares both, a bool and an i64, each"
    " read by its own name alone, and keys by neither, as a part year is the"
    " period it names"
)


@pytest.mark.parametrize(
    ("old", "new"),
    [
        pytest.param(LAST_QUARTER, "", id="no last quarter"),
        pytest.param(PART_YEAR_FLAG, "", id="no flag"),
        pytest.param(
            PART_YEAR_FLAG, PART_YEAR_FLAG.replace('"bool"', '"str"'), id="not a bool"
        ),
        pytest.param(
            LAST_QUARTER,
            LAST_QUARTER.replace('"i64"', '"str"'),
            id="the quarter as text",
        ),
        pytest.param(
            PART_YEAR_FLAG,
            f'{PART_YEAR_FLAG}source_name = "Part year"\n',
            id="the flag read from a header cell",
        ),
        pytest.param(
            LAST_QUARTER,
            f'{LAST_QUARTER}also_named = ["Quarter"]\n',
            id="the quarter read from either",
        ),
        pytest.param(
            'primary_key = ["area_code", "period"]',
            'primary_key = ["area_code", "part_year", "period"]',
            id="keyed by the flag",
        ),
    ],
)
def test_the_columns_of_a_part_year_are_checked_as_they_load(
    tmp_path: Path, old: str, new: str
) -> None:
    # The reader of the table's period columns adds both under their own
    # names, so no header cell is read into either
    assert old in PART_YEARS_SPREADSHEET
    text = PART_YEARS_SPREADSHEET.replace(old, new, 1)
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert PART_YEARS_DECLARED in _problems(path=path)


@pytest.mark.parametrize("column", ["part_year", "last_quarter"])
def test_the_columns_of_a_part_year_tell_no_rows_another_declaration_reads(
    tmp_path: Path, column: str
) -> None:
    # As the reader adds them once the sheet's own rows are read, as it does
    # the period and the value
    old = "period_columns = true\n"
    text = PART_YEARS_SPREADSHEET.replace(
        old, f'{old}rows_elsewhere_by = "{column}"\nrows_elsewhere = "true"\n', 1
    )
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert (
        f"source.params: params.rows_elsewhere_by names {column}, which"
        " params.period_columns adds once the sheet's own rows are read, so it"
        " tells none of them"
    ) in _problems(path=path)


def test_a_table_of_no_period_columns_reads_a_part_year_column_from_its_sheet(
    tmp_path: Path,
) -> None:
    # From its sheet, as any column, as no reader adds it there
    text = SPREADSHEET + PART_YEAR_FLAG.replace(
        '"bool"', '"str"\nsource_name = "Part year"'
    )
    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.visits", text=text)
    )

    assert declaration.table is not None
    assert declaration.table.columns["part_year"].source_name == "Part year"


def test_a_table_that_says_how_a_period_of_a_second_kind_is_headed_loads(
    tmp_path: Path,
) -> None:
    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="example.homes", text=MONTHS_SPREADSHEET
        )
    )

    assert declaration.source is not None
    assert declaration.source.params["month_periods"] == MONTHS


# The columns the reader adds for a period of a second kind, as
# MONTHS_SPREADSHEET declares them, and its key
PERIOD_MONTH = '[table.columns.period_month]\ndtype = "str"\n'
MONTH_NAMED = '[table.columns.month_named]\ndtype = "bool"\n'
NAMED_KEY = 'primary_key = ["area_code", "month_named", "period"]'
MONTHS_DECLARED = (
    "table: params.month_periods reads each period of a second kind as its year,"
    " adding period_month, its month as its header writes it, and month_named,"
    " true where it is of that kind, so the table declares both, a str and a"
    " bool, each read by its own name alone, and keys by month_named, as a"
    " period of each kind may name one year"
)


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        pytest.param(
            "period_columns = true\n",
            "",
            "source.params: params.month_periods says how a table of period"
            " columns heads its periods of a second kind, so is given only beside"
            " params.period_columns = true",
            id="periods not columns",
        ),
        pytest.param(
            f'month_periods = "{MONTHS}"\n',
            'month_periods = "Year ending %B"\n',
            "source.params: params.month_periods reads as the header cell of a"
            " period of the second kind does, as a time_format writes it",
            id="no year",
        ),
        pytest.param(PERIOD_MONTH, "", MONTHS_DECLARED, id="no month declared"),
        pytest.param(
            PERIOD_MONTH,
            f'{PERIOD_MONTH}source_name = "Month"\n',
            MONTHS_DECLARED,
            id="the month read from a header cell",
        ),
        pytest.param(
            PERIOD_MONTH,
            PERIOD_MONTH.replace('"str"', '"date"'),
            MONTHS_DECLARED,
            id="the month as a date",
        ),
        pytest.param(
            MONTH_NAMED,
            MONTH_NAMED.replace('"bool"', '"str"'),
            MONTHS_DECLARED,
            id="its kind as text",
        ),
        pytest.param(
            NAMED_KEY,
            'primary_key = ["area_code", "period"]',
            MONTHS_DECLARED,
            id="not keyed by its kind",
        ),
    ],
)
def test_a_heading_of_a_second_kind_and_its_columns_are_checked_as_they_load(
    tmp_path: Path, old: str, new: str, expected: str
) -> None:
    # Before anything is fetched, as each layout parameter is
    assert old in MONTHS_SPREADSHEET
    text = MONTHS_SPREADSHEET.replace(old, new, 1)
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert expected in _problems(path=path)


@pytest.mark.parametrize("column", ["period_month", "month_named"])
def test_the_month_of_a_period_of_a_second_kind_tells_no_rows_elsewhere(
    tmp_path: Path, column: str
) -> None:
    # As the reader adds it, and whether a period is of that kind, once the
    # sheet's own rows are read, as it does the period and the value
    old = f'month_periods = "{MONTHS}"\n'
    assert old in MONTHS_SPREADSHEET
    text = MONTHS_SPREADSHEET.replace(
        old, f'{old}rows_elsewhere_by = "{column}"\nrows_elsewhere = "true"\n', 1
    )
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert (
        f"source.params: params.rows_elsewhere_by names {column}, which"
        " params.month_periods adds once the sheet's own rows are read, so it"
        " tells none of them"
    ) in _problems(path=path)


def test_a_table_that_says_which_rows_lead_a_group_loads(tmp_path: Path) -> None:
    # As a table of districts puts each combined authority's row before its
    # districts
    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="example.homes", text=GROUPED_SPREADSHEET
        )
    )

    assert declaration.source is not None
    assert declaration.source.params["group_rows"] == GROUPS


def test_a_table_that_names_the_rows_each_group_row_leads_loads(
    tmp_path: Path,
) -> None:
    # As a table of people by age names the bands each group of people has
    old = 'group_named_by = "area_code"\n'
    text = GROUPED_SPREADSHEET.replace(old, f'{old}group_members = "{MEMBERS}"\n', 1)
    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.homes", text=text)
    )

    assert declaration.source is not None
    assert declaration.source.params["group_members"] == MEMBERS


GROUP_DECLARED = (
    "table: params.group_rows reads each row with the name of the group row at"
    " or above it, adding group_name, so the table declares it, a str read by"
    " its own name alone"
)


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        pytest.param(GROUP_COLUMN, "", GROUP_DECLARED, id="the group not declared"),
        pytest.param(
            GROUP_COLUMN,
            GROUP_COLUMN.replace('"str"', '"i64"'),
            GROUP_DECLARED,
            id="the group as a number",
        ),
        pytest.param(
            GROUP_COLUMN,
            f'{GROUP_COLUMN.rstrip()}\nsource_name = "Group"\n\n',
            GROUP_DECLARED,
            id="the group read from a header cell",
        ),
        pytest.param(
            'group_rows_by = "area_name"\n',
            'group_rows_by = "area"\n',
            "source.params: params.group_rows_by names area, which the table does"
            " not declare",
            id="a column that tells them not declared",
        ),
        pytest.param(
            'group_named_by = "area_code"\n',
            'group_named_by = "code"\n',
            "source.params: params.group_named_by names code, which the table does"
            " not declare",
            id="a column that names them not declared",
        ),
        pytest.param(
            'group_rows_by = "area_name"\n',
            'group_rows_by = "period"\n',
            "source.params: params.group_rows_by names period, which"
            " params.period_columns adds once the sheet's own rows are read, so it"
            " tells none of the group rows",
            id="a column the reader of periods adds",
        ),
        pytest.param(
            'group_named_by = "area_code"\n',
            'group_named_by = "group_name"\n',
            "source.params: params.group_named_by names group_name, which"
            " params.group_rows adds once the sheet's own rows are read, so it"
            " names none of their groups",
            id="the group itself",
        ),
        pytest.param(
            'group_rows_by = "area_name"\n',
            'group_rows_by = "group_name"\n',
            "source.params: params.group_rows_by names group_name, which"
            " params.group_rows adds once the sheet's own rows are read, so it"
            " tells none of the group rows",
            id="the group telling its rows",
        ),
        pytest.param(
            'group_named_by = "area_code"\n',
            'group_named_by = "area_code"\nperiod_cells = "group_name"\n',
            "source.params: params.period_cells names group_name, which"
            " params.group_rows adds once the sheet's own rows are read, so none"
            " of its cells would be read as a period",
            id="the group as a column of periods",
        ),
        pytest.param(
            GROUPED_MAP,
            "",
            "source.params: params.group_rows_by names area_name, which has no map"
            " of the labels the table reads, so a group row a release adds would be"
            " read unseen as a row of the group above it rather than fail the"
            " build",
            id="a column of no map",
        ),
        pytest.param(
            'group_named_by = "area_code"\n',
            "",
            "source.params: params.group_rows, params.group_rows_by and"
            " params.group_named_by are given together",
            id="no column names them",
        ),
        pytest.param(
            'group_named_by = "area_code"\n',
            'group_named_by = "area_code"\n'
            'group_members = "Fixture Region: Fixtureland | Fixture Town"\n',
            "source.params: params.group_members gives Fixture Town, which the map"
            " of area_name does not read, nor another declaration, so no row of it"
            " would build",
            id="a row the map does not read",
        ),
        pytest.param(
            'group_named_by = "area_code"\n',
            'group_named_by = "area_code"\ngroup_members = "Fixtureland"\n',
            "source.params: params.group_members is each group row's label, then :"
            " and the labels of the rows it leads",
            id="rows of no group row",
        ),
        pytest.param(
            'fetch = "http_spreadsheet"\n',
            'fetch = "http_file"\n',
            "source.params: params.group_rows is read by the config-driven build of"
            " a workbook's table alone, so a source of no table, of one with a"
            " build of its own, or of no workbook, gives none",
            id="no build reads them",
        ),
    ],
)
def test_the_rows_that_lead_a_group_are_checked_as_they_load(
    tmp_path: Path, old: str, new: str, expected: str
) -> None:
    # Before anything is fetched, as each layout parameter is
    assert old in GROUPED_SPREADSHEET
    text = GROUPED_SPREADSHEET.replace(old, new, 1)
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert expected in _problems(path=path)


def test_the_name_of_a_rows_group_tells_no_rows_elsewhere(tmp_path: Path) -> None:
    # As the reader adds it once the sheet's own rows are read, as it does the
    # period and the value
    old = 'group_named_by = "area_code"\n'
    assert old in GROUPED_SPREADSHEET
    text = GROUPED_SPREADSHEET.replace(
        old, f'{old}rows_elsewhere_by = "group_name"\nrows_elsewhere = "Other"\n', 1
    )
    path = write_declaration(directory=tmp_path, name="example.homes", text=text)

    assert (
        "source.params: params.rows_elsewhere_by names group_name, which"
        " params.group_rows adds once the sheet's own rows are read, so it tells"
        " none of them"
    ) in _problems(path=path)


NO_SHEET = 'sheet = "Table_1"\n'
NO_CELL = ('header = "A4"\n', 'header = "A0"\n')


def _of_pattern(*, pattern: str, table: bool, old: str, new: str) -> str:
    # SPREADSHEET fetched by another pattern, with or without its table, and
    # one change to it
    text = SPREADSHEET.replace(
        'fetch = "http_spreadsheet"', f'fetch = "{pattern}"', 1
    ).replace(old, new, 1)
    return text if table else text.partition("[table]")[0]


@pytest.mark.parametrize(
    ("pattern", "table"),
    [
        pytest.param("http_spreadsheet", True, id="http_spreadsheet, a table"),
        pytest.param("ons_dataset", True, id="ons_dataset, a table"),
        # Its fetch finds its file by params that carry the layout, so one
        # without it would load and never fetch
        pytest.param("ons_dataset", False, id="ons_dataset, no table"),
        pytest.param("govuk_spreadsheet", True, id="govuk_spreadsheet, a table"),
        pytest.param("govuk_spreadsheet", False, id="govuk_spreadsheet, no table"),
    ],
)
def test_a_workbook_source_without_its_sheet_is_refused_naming_its_pattern(
    tmp_path: Path, pattern: str, *, table: bool
) -> None:
    text = _of_pattern(pattern=pattern, table=table, old=NO_SHEET, new="")
    path = write_declaration(directory=tmp_path, name="example.visits", text=text)

    assert (
        f"source.params: {pattern} needs params.sheet and params.header"
    ) in _problems(path=path)


@pytest.mark.parametrize(
    ("pattern", "table"),
    [
        pytest.param("http_spreadsheet", True, id="http_spreadsheet, a table"),
        pytest.param("ons_dataset", True, id="ons_dataset, a table"),
        pytest.param("ons_dataset", False, id="ons_dataset, no table"),
        pytest.param("govuk_spreadsheet", True, id="govuk_spreadsheet, a table"),
        pytest.param("govuk_spreadsheet", False, id="govuk_spreadsheet, no table"),
    ],
)
def test_a_workbook_source_whose_header_is_no_cell_is_refused(
    tmp_path: Path, pattern: str, *, table: bool
) -> None:
    text = _of_pattern(pattern=pattern, table=table, old=NO_CELL[0], new=NO_CELL[1])
    path = write_declaration(directory=tmp_path, name="example.visits", text=text)

    assert "source.params: 'A0' is not a cell" in _problems(path=path)


# The patterns whose fetch finds a workbook through a page, by params that
# carry its layout
FOUND = ["ons_dataset", "govuk_spreadsheet"]


@pytest.mark.parametrize("pattern", FOUND)
def test_a_table_a_page_leads_to_needs_a_header_row(
    tmp_path: Path, pattern: str
) -> None:
    # Its build is http_spreadsheet's, so it is refused as that one's is,
    # naming its own pattern
    text = _of_pattern(pattern=pattern, table=True, old="header_row = true\n", new="")
    path = write_declaration(directory=tmp_path, name="example.visits", text=text)

    assert f"table: {pattern} reads a table by the names in its header" in (
        _problems(path=path)
    )


@pytest.mark.parametrize("pattern", FOUND)
def test_a_workbook_a_page_leads_to_kept_as_bytes_alone_loads_with_its_layout(
    tmp_path: Path, pattern: str
) -> None:
    text = _of_pattern(pattern=pattern, table=False, old="", new="")

    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.visits", text=text)
    )

    assert declaration.table is None


def test_a_table_on_a_sheet_a_govuk_page_attaches_loads(tmp_path: Path) -> None:
    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="example.visits", text=GOVUK_SPREADSHEET
        )
    )

    assert declaration.source is not None
    assert declaration.source.fetch == "govuk_spreadsheet"
    assert declaration.source.params["filename_prefix"] == "visits_"


# How a GOV.UK page's editions of the workbook are dated, as a source gives it
EDITIONS_DATED = '[source.params]\nfilename_date = "{written}"\nmonths_back = 15\n'


@pytest.mark.parametrize(
    "written",
    ["%d%b%y", "%Y-%m-%d", "{financial_year}", "%%%d%b%y"],
    ids=["a short year", "a long year", "a financial year", "after a percent sign"],
)
def test_a_day_of_an_edition_that_writes_its_year_loads(
    tmp_path: Path, written: str
) -> None:
    text = GOVUK_SPREADSHEET.replace(
        "[source.params]\n", EDITIONS_DATED.format(written=written), 1
    )

    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.visits", text=text)
    )

    assert declaration.source is not None
    assert declaration.source.params["filename_date"] == written


@pytest.mark.parametrize(
    "written",
    ["%d%b", "%m-%d", "17Sep", "%%y%d%b"],
    ids=["a day and month", "a month and day", "no code", "a percent sign and y"],
)
def test_a_day_of_an_edition_that_writes_no_year_is_refused_as_it_loads(
    tmp_path: Path, written: str
) -> None:
    # As strptime reads a day of no year as one of 1900, so the newest would be
    # chosen by its day of the year alone
    text = GOVUK_SPREADSHEET.replace(
        "[source.params]\n", EDITIONS_DATED.format(written=written), 1
    )
    path = write_declaration(directory=tmp_path, name="example.visits", text=text)

    assert (
        f"source.params.filename_date: {written} writes no year, by %Y or %y or"
        " {financial_year}, so each edition's day would be read as one of 1900, and"
        " the newest chosen by its day of the year alone"
    ) in _problems(path=path)


def test_a_workbook_kept_as_bytes_alone_needs_no_layout(tmp_path: Path) -> None:
    # Nothing reads a table from it
    text = SPREADSHEET.replace('sheet = "Table_1"\n', "", 1).partition("[table]")[0]

    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.visits", text=text)
    )

    assert declaration.table is None


# A column a release added in 2022, beside MINIMAL's id
ADDED_IN_2022 = '\n[table.columns.code]\ndtype = "str"\nfirst_key = "2022"\n'


def test_a_column_says_the_keys_whose_files_have_it(tmp_path: Path) -> None:
    text = (
        MINIMAL
        + ADDED_IN_2022
        + '\n[table.columns.old]\ndtype = "i64"\nlast_key = "2021"\n'
    )
    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.sales", text=text)
    )

    assert declaration.table is not None
    assert declaration.table.ranged() == ["code", "old"]
    assert declaration.table.source_names_in(key="2021") == {"id": "id", "old": "old"}
    assert declaration.table.source_names_in(key="2022") == {
        "id": "id",
        "code": "code",
    }


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        pytest.param(
            'first_key = "2022"',
            'first_key = "2022"\nlast_key = "2021"',
            "last_key 2021 is before first_key 2022",
            id="ends out of order",
        ),
        pytest.param(
            'first_key = "2022"',
            'first_key = "2022-05"',
            "table.columns.code.first_key '2022-05' is not a year key",
            id="an end of another step",
        ),
        pytest.param(
            'first_key = "2022"',
            'last_key = "22"',
            "table.columns.code.last_key '22' is not a year key",
            id="an end not a key",
        ),
        pytest.param(
            'primary_key = ["id"]',
            'primary_key = ["id", "code"]',
            "a primary key or a shape is never null, so code cannot have a first_key",
            id="a key column",
        ),
        pytest.param(
            'dtype = "str"\nfirst_key',
            'dtype = "geometry"\nfirst_key',
            "a primary key or a shape is never null, so code cannot have a first_key",
            id="a shape",
        ),
        pytest.param(
            'dtype = "str"\nfirst_key',
            'dtype = "date"\nkind = "event_date"\nfirst_key',
            "table.columns.code.kind: a column of kind event_date is never null,"
            " so it cannot be absent from some keys",
            id="a kind never null",
        ),
        pytest.param(
            'kind = "range"\nstep = "year"\nstart = "2020"',
            'kind = "static"\nvalues = ["2020", "2022"]',
            "the keys need a step: range or discovered",
            id="keys with no step",
        ),
        pytest.param(
            'kind = "range"\nstep = "year"\nstart = "2020"',
            NEWEST,
            "the keys need a step: range or discovered",
            id="the one key of the newest file",
        ),
        pytest.param(
            'attribution = "Synthetic"',
            'attribution = "Synthetic"\nbuild = "fryer.derive.sales:by_code"',
            "a table with a build of its own gives none of them: code",
            id="a build of its own",
        ),
    ],
)
def test_a_column_absent_from_some_keys_is_refused_where_it_cannot_be(
    tmp_path: Path, old: str, new: str, expected: str
) -> None:
    text = MINIMAL + ADDED_IN_2022
    assert old in text
    path = write_declaration(
        directory=tmp_path, name="example.sales", text=text.replace(old, new, 1)
    )

    assert expected in _problems(path=path)


# A column a republished year's file lacks, and a day it writes otherwise,
# though its key sorts between keys whose files are laid out alike
REPUBLISHED = (
    '\n[table.columns.code]\ndtype = "str"\nabsent_from = ["2021-revised"]\n'
    '\n[table.columns.sold]\ndtype = "date"\n'
    'time_format_in = { "2021-revised" = "%d/%m/%Y" }\n'
)


def test_a_column_says_the_keys_whose_files_lack_it_or_write_it_otherwise(
    tmp_path: Path,
) -> None:
    declaration = load_declaration(
        path=write_declaration(
            directory=tmp_path, name="example.sales", text=MINIMAL + REPUBLISHED
        )
    )

    table = declaration.table
    assert table is not None
    assert table.ranged() == ["code"]
    assert list(table.source_names_in(key="2021-revised")) == ["id", "sold"]
    assert list(table.source_names_in(key="2022")) == ["id", "code", "sold"]
    sold = table.columns["sold"]
    assert sold.time_format_of(key="2021-revised") == "%d/%m/%Y"
    assert sold.time_format_of(key="2022") is None


def test_a_key_named_needs_no_step_as_it_is_matched_as_written(
    tmp_path: Path,
) -> None:
    text = (MINIMAL + REPUBLISHED).replace(
        'kind = "range"\nstep = "year"\nstart = "2020"',
        'kind = "static"\nvalues = ["2021", "2021-revised"]',
        1,
    )

    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.sales", text=text)
    )

    assert declaration.table is not None
    assert declaration.table.ranged() == ["code"]


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        pytest.param(
            '["2021-revised"]',
            '["2021-revised", "2021-revised"]',
            "absent_from lists a key more than once",
            id="a key twice",
        ),
        pytest.param(
            'primary_key = ["id"]',
            'primary_key = ["id", "code"]',
            "so code cannot have a first_key, last_key or absent_from",
            id="a key column",
        ),
        pytest.param(
            'dtype = "str"\nabsent_from',
            'dtype = "geometry"\nabsent_from',
            "so code cannot have a first_key, last_key or absent_from",
            id="a shape",
        ),
        pytest.param(
            'dtype = "str"\nabsent_from',
            'dtype = "date"\nkind = "event_date"\nabsent_from',
            "table.columns.code.kind: a column of kind event_date is never null,"
            " so it cannot be absent from some keys",
            id="a kind never null",
        ),
        pytest.param(
            'dtype = "date"\ntime_format_in',
            'dtype = "str"\ntime_format_in',
            "time_format_in says how a date or datetime is written, so dtype must"
            " be date or datetime, not str",
            id="a format of text",
        ),
        pytest.param(
            '= "%d/%m/%Y" }',
            '= "" }',
            "String should have at least 1 character",
            id="an empty format",
        ),
        pytest.param(
            'attribution = "Synthetic"',
            'attribution = "Synthetic"\nbuild = "fryer.derive.sales:by_code"',
            "a table with a build of its own gives none of them: code, sold",
            id="a build of its own",
        ),
    ],
)
def test_a_key_named_is_refused_where_it_cannot_be(
    tmp_path: Path, old: str, new: str, expected: str
) -> None:
    text = MINIMAL + REPUBLISHED
    assert old in text
    path = write_declaration(
        directory=tmp_path, name="example.sales", text=text.replace(old, new, 1)
    )

    assert expected in _problems(path=path)


REPEATS = ('primary_key = ["id"]\n', 'primary_key = ["id"]\nrepeats_keys = true\n')


def test_a_table_whose_source_repeats_keys_is_built_with_a_column_more(
    tmp_path: Path,
) -> None:
    text = MINIMAL.replace(*REPEATS, 1)
    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.sales", text=text)
    )

    table = declaration.table
    assert table is not None
    assert table.primary_key == ("id",)
    assert table.built_key() == ("id", REPEAT)
    assert {name: each.dtype for name, each in table.built_columns().items()} == {
        "id": DType.STR,
        REPEAT: DType.I64,
    }


def test_a_table_whose_source_repeats_no_key_is_built_as_declared(
    tmp_path: Path,
) -> None:
    # Free to name a column for what the build adds elsewhere
    text = MINIMAL + '\n[table.columns.repeat]\ndtype = "i64"\n'
    declaration = load_declaration(
        path=write_declaration(directory=tmp_path, name="example.sales", text=text)
    )

    table = declaration.table
    assert table is not None
    assert not table.repeats_keys
    assert table.built_key() == table.primary_key
    assert table.built_columns() == table.columns


@pytest.mark.parametrize(
    ("name", "text", "expected"),
    [
        pytest.param(
            "example.sales",
            MINIMAL.replace(*REPEATS, 1) + '\n[table.columns.repeat]\ndtype = "i64"\n',
            "repeats_keys adds the column repeat, so the table cannot declare one"
            " of that name",
            id="a column of the name the build adds",
        ),
        pytest.param(
            "example.sales",
            MINIMAL.replace(*REPEATS, 1).replace(
                'attribution = "Synthetic"',
                'attribution = "Synthetic"\nbuild = "fryer.derive.sales:clean"',
                1,
            ),
            "repeats_keys is read by the config-driven build, so a table with a"
            " build of its own does not set it",
            id="a build of its own",
        ),
        pytest.param(
            "derived.sales_by_area",
            DERIVED.replace(
                'primary_key = ["area"]\n',
                'primary_key = ["area"]\nrepeats_keys = true\n',
                1,
            ),
            "repeats_keys is read by the config-driven build",
            id="an asset built from others",
        ),
    ],
)
def test_repeated_keys_are_refused_where_the_build_cannot_number_them(
    tmp_path: Path, name: str, text: str, expected: str
) -> None:
    path = write_declaration(directory=tmp_path, name=name, text=text)

    assert expected in _problems(path=path)

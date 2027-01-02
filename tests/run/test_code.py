import shutil
import tomllib
from pathlib import Path
from unittest import mock

import pytest

from fryer.clean.configured import build_configured
from fryer.clean.configured_features import build_features
from fryer.clean.configured_gho import build_gho
from fryer.clean.configured_publications import build_publications
from fryer.clean.configured_spreadsheet import build_spreadsheet
from fryer.clean.configured_time_series import build_time_series
from fryer.clean.configured_ukhsa import build_ukhsa
from fryer.clean.configured_world_bank import build_world_bank
from fryer.clean.repeats import number_repeats
from fryer.clean.sdmx_grouped import build_sdmx_grouped
from fryer.clean.unquoted_header import build_unquoted_header
from fryer.clean.zipped import build_zipped
from fryer.core.code_hash import ModuleRead, ReachedCode, reached_code
from fryer.core.data_id import DataIdParts, data_id
from fryer.core.declaration import Declaration
from fryer.core.graph import Graph, load_graph
from fryer.fetch import govuk_spreadsheet
from fryer.run.code import (
    Code,
    UnsupportedError,
    code_hashes,
    source_of,
    table_of,
)
from fryer.run.patterns import PATTERNS
from tests.core.declarations import DERIVED, MINIMAL, SPREADSHEET

SRC = Path(__file__).parents[2] / "src"
DATASETS = Path(__file__).parents[2] / "datasets"
SALES = "land_registry.price_paid"
RAW = f"raw.{SALES}"
ENVIRONMENT = "e" * 64
INPUTS = "1" * 64
# Not the default, so a source that names it is told apart
SHRINK = 0.2
# A change of logic in each module a config-driven build reads its raw through
LOGIC = {
    "fryer/clean/headerless.py": (
        'missing_columns="insert"',
        'missing_columns="raise"',
    ),
    "fryer/clean/headed.py": ("has_header=True", "has_header=False"),
    "fryer/clean/written.py": ('EMPTY = ""', 'EMPTY = "-"'),
    "fryer/clean/table.py": ("if source != name", "if source"),
    "fryer/clean/cast.py": ("strict=True", "strict=False"),
    "fryer/clean/repeats.py": ("pl.int_range(1,", "pl.int_range(0,"),
}


def _code(*, source: Path) -> Code:
    return Code(
        source=source,
        environment_hash=ENVIRONMENT,
        git_sha="0" * 40,
        git_dirty=False,
        image_digest=None,
    )


def _graph(*, tmp_path: Path, text: str, name: str) -> Graph:
    folder = tmp_path / "datasets"
    folder.mkdir()
    (folder / f"{name}.toml").write_text(text, encoding="utf-8")
    return load_graph(directory=folder)


def _change(*, path: Path, change: tuple[str, str]) -> None:
    # A change of logic in a copy of the source, which must find what it changes
    old, new = change
    text = path.read_text(encoding="utf-8")
    assert old in text
    path.write_text(text.replace(old, new, 1), encoding="utf-8")


def _data_id(*, source: Path, datasets: Path) -> str:
    hashes = code_hashes(
        graph=load_graph(directory=datasets), code=_code(source=source), assets=[SALES]
    )
    parts = DataIdParts(**hashes.tables[SALES].model_dump(), inputs_hash=INPUTS)
    return data_id(parts=parts)


def test_a_config_driven_build_follows_its_reader_and_its_cleaning() -> None:
    reached = reached_code(root=SRC, entries=(build_configured.__module__,))

    assert {
        "fryer.clean.configured",
        "fryer.clean.headed",
        "fryer.clean.headerless",
        "fryer.clean.nulls",
        "fryer.clean.written",
        "fryer.clean.refuse",
        "fryer.clean.table",
        "fryer.clean.cast",
        "fryer.clean.codes",
        "fryer.clean.rename",
    } <= set(reached.modules)
    assert not [
        module
        for module in reached.modules
        if module.startswith(("fryer.store", "fryer.fetch", "fryer.run"))
    ]


@pytest.mark.parametrize(("module", "change"), list(LOGIC.items()), ids=list(LOGIC))
def test_a_change_to_the_reader_or_the_cleaning_changes_the_data_id(
    tmp_path: Path, module: str, change: tuple[str, str]
) -> None:
    shutil.copytree(SRC / "fryer", tmp_path / "fryer")
    _change(path=tmp_path / module, change=change)

    assert _data_id(source=tmp_path, datasets=DATASETS) != _data_id(
        source=SRC, datasets=DATASETS
    )


def test_a_change_to_the_runner_does_not_change_the_data_id(tmp_path: Path) -> None:
    shutil.copytree(SRC / "fryer", tmp_path / "fryer")
    runner = tmp_path / "fryer/run/runner.py"
    runner.write_text(runner.read_text(encoding="utf-8") + "\nX = 1\n")

    assert _data_id(source=tmp_path, datasets=DATASETS) == _data_id(
        source=SRC, datasets=DATASETS
    )


def test_how_far_a_raw_file_may_shrink_does_not_change_the_data_id(
    tmp_path: Path,
) -> None:
    # A threshold, so tuning it sends no key back through promotion
    shutil.copytree(DATASETS, tmp_path / "datasets")
    path = tmp_path / f"datasets/{SALES}.toml"
    text = path.read_text(encoding="utf-8")
    old = 'fetch = "http_file"\n'
    assert old in text
    path.write_text(
        text.replace(old, f"{old}max_shrink = {SHRINK}\n", 1), encoding="utf-8"
    )
    shrinking = load_graph(directory=tmp_path / "datasets").declarations[SALES]
    assert shrinking.source is not None
    assert shrinking.source.max_shrink == SHRINK

    assert _data_id(source=SRC, datasets=tmp_path / "datasets") == _data_id(
        source=SRC, datasets=DATASETS
    )


def test_the_parts_of_a_table_and_the_fetch_code_are_hashed() -> None:
    graph = load_graph(directory=DATASETS)

    hashes = code_hashes(graph=graph, code=_code(source=SRC), assets=[RAW, SALES])

    assert list(hashes.fetches) == [RAW]
    assert hashes.fetches[RAW] == (
        reached_code(root=SRC, entries=("fryer.fetch.http_file",)).code_hash
    )
    assert list(hashes.tables) == [SALES]
    assert hashes.tables[SALES].environment_hash == ENVIRONMENT


def test_a_module_that_assets_share_is_read_once_a_call() -> None:
    # A plan names every asset, most share the module that fetches or builds
    # them, and those modules share most of what they reach, so each module
    # is read once a plan, not once an asset or once a module that reaches it,
    # and each module an asset names is followed once, not once an asset.
    # Counted by what each makes: a ModuleRead a read, a ReachedCode a follow
    graph = load_graph(directory=DATASETS)
    tables = [
        "nhs_england.ae_attendances_and_emergency_admissions",
        "nhs_england.cancelled_elective_operations",
    ]
    raws = [f"raw.{table}" for table in tables]
    fetch = reached_code(root=SRC, entries=("fryer.fetch.http_file",))
    build = reached_code(root=SRC, entries=(build_configured.__module__,))

    with (
        mock.patch("fryer.core.code_hash.ModuleRead", wraps=ModuleRead) as read,
        mock.patch("fryer.core.code_hash.ReachedCode", wraps=ReachedCode) as followed,
    ):
        hashes = code_hashes(graph=graph, code=_code(source=SRC), assets=raws + tables)

    # Each reaches fryer's core, so reading each alone would read it twice
    assert set(fetch.modules) & set(build.modules)
    assert read.call_count == len({*fetch.modules, *build.modules})
    assert followed.call_count == len(
        {"fryer.fetch.http_file", build_configured.__module__}
    )
    assert {hashes.fetches[raw] for raw in raws} == {fetch.code_hash}
    assert {hashes.tables[table].code_hash for table in tables} == {build.code_hash}


def test_a_later_call_reads_the_code_as_it_is_then(tmp_path: Path) -> None:
    # What one call followed is not kept for the next, so a change made
    # between two plans of one checkout changes the data id
    shutil.copytree(SRC / "fryer", tmp_path / "fryer")
    before = _data_id(source=tmp_path, datasets=DATASETS)
    module, change = next(iter(LOGIC.items()))
    _change(path=tmp_path / module, change=change)

    assert _data_id(source=tmp_path, datasets=DATASETS) != before


def test_a_named_build_is_refused(tmp_path: Path) -> None:
    text = MINIMAL.replace("[source]", 'build = "fryer.derive.sales:clean"\n\n[source]')
    graph = _graph(tmp_path=tmp_path, text=text, name="example.sales")

    with pytest.raises(UnsupportedError) as raised:
        code_hashes(graph=graph, code=_code(source=SRC), assets=["example.sales"])

    assert "example.sales names a build, fryer.derive.sales:clean" in str(raised.value)


def test_a_fetch_pattern_the_runner_has_not_got_is_refused(tmp_path: Path) -> None:
    text = MINIMAL.replace('fetch = "http_file"', 'fetch = "feed"')
    graph = _graph(tmp_path=tmp_path, text=text, name="example.sales")

    with pytest.raises(UnsupportedError) as raised:
        code_hashes(graph=graph, code=_code(source=SRC), assets=["raw.example.sales"])

    assert "raw.example.sales is fetched by feed" in str(raised.value)


def test_what_a_declaration_does_not_have_is_refused() -> None:
    derived = Declaration.model_validate(tomllib.loads(DERIVED))
    raw_only = Declaration.model_validate(
        tomllib.loads(MINIMAL.partition("[table]")[0])
    )

    with pytest.raises(UnsupportedError) as no_source:
        source_of(declaration=derived)
    with pytest.raises(UnsupportedError) as no_table:
        table_of(declaration=raw_only)

    assert "derived.sales_by_area has no source" in str(no_source.value)
    assert "example.sales declares no table" in str(no_table.value)


def test_a_zip_is_hashed_by_its_own_fetch_and_reader() -> None:
    graph = load_graph(directory=DATASETS)
    crime = "police.street_crime"

    hashes = code_hashes(
        graph=graph, code=_code(source=SRC), assets=[f"raw.{crime}", crime]
    )

    assert hashes.fetches[f"raw.{crime}"] == (
        reached_code(root=SRC, entries=("fryer.fetch.http_zip",)).code_hash
    )
    reader = reached_code(root=SRC, entries=(build_zipped.__module__,))
    assert hashes.tables[crime].code_hash == reader.code_hash
    # It reads the members safely, by their header rows or by position, and
    # cleans what it reads, and does not reach the build of a single file
    assert {
        "fryer.core.zip_members",
        "fryer.clean.headed",
        "fryer.clean.headerless",
        "fryer.clean.table",
    } <= set(reader.modules)
    assert "fryer.clean.configured" not in reader.modules


REGIONS = "ons.regions_december_2023"


def test_a_build_of_features_follows_its_reader_and_its_cleaning() -> None:
    reached = reached_code(root=SRC, entries=(build_features.__module__,))

    assert {
        "fryer.clean.configured_features",
        "fryer.clean.feature_pages",
        "fryer.clean.wkb",
        "fryer.clean.table",
        "fryer.clean.cast",
    } <= set(reached.modules)
    assert "fryer.clean.headerless" not in reached.modules
    assert not [
        module
        for module in reached.modules
        if module.startswith(("fryer.store", "fryer.fetch", "fryer.run"))
    ]


def test_a_build_of_world_bank_records_follows_its_reader_and_its_cleaning() -> None:
    reached = reached_code(root=SRC, entries=(build_world_bank.__module__,))

    assert {
        "fryer.clean.configured_world_bank",
        "fryer.clean.world_bank_pages",
        "fryer.clean.json_records",
        "fryer.clean.json_text",
        "fryer.clean.table",
    } <= set(reached.modules)
    # It shares how JSON is read as text with the reader of features, no more
    assert "fryer.clean.feature_pages" not in reached.modules
    assert not [
        module
        for module in reached.modules
        if module.startswith(("fryer.store", "fryer.fetch", "fryer.run"))
    ]


def test_a_build_of_gho_records_follows_its_reader_and_its_cleaning() -> None:
    reached = reached_code(root=SRC, entries=(build_gho.__module__,))

    assert {
        "fryer.clean.configured_gho",
        "fryer.clean.gho_answers",
        "fryer.clean.json_records",
        "fryer.clean.json_text",
        "fryer.clean.table",
    } <= set(reached.modules)
    # It shares how JSON records are read with the World Bank's reader, no more
    assert "fryer.clean.world_bank_pages" not in reached.modules
    assert not [
        module
        for module in reached.modules
        if module.startswith(("fryer.store", "fryer.fetch", "fryer.run"))
    ]


def test_a_build_of_ukhsa_records_follows_its_reader_and_its_cleaning() -> None:
    reached = reached_code(root=SRC, entries=(build_ukhsa.__module__,))

    assert {
        "fryer.clean.configured_ukhsa",
        "fryer.clean.ukhsa_pages",
        "fryer.core.ukhsa_page",
        "fryer.clean.json_records",
        "fryer.clean.json_text",
        "fryer.clean.table",
    } <= set(reached.modules)
    # It shares how JSON records are read with the World Bank's reader, no more
    assert "fryer.clean.world_bank_pages" not in reached.modules
    assert not [
        module
        for module in reached.modules
        if module.startswith(("fryer.store", "fryer.fetch", "fryer.run"))
    ]


def test_each_fetch_pattern_hashes_its_own_fetch_and_build() -> None:
    graph = load_graph(directory=DATASETS)

    hashes = code_hashes(
        graph=graph, code=_code(source=SRC), assets=[f"raw.{REGIONS}", REGIONS]
    )

    assert hashes.fetches[f"raw.{REGIONS}"] == (
        reached_code(root=SRC, entries=("fryer.fetch.arcgis_paged",)).code_hash
    )
    assert hashes.tables[REGIONS].code_hash == (
        reached_code(root=SRC, entries=("fryer.clean.configured_features",)).code_hash
    )


def test_an_ons_time_series_is_hashed_by_the_file_fetch_and_its_own_reader() -> None:
    graph = load_graph(directory=DATASETS)
    prices = "ons.consumer_price_inflation"

    hashes = code_hashes(
        graph=graph, code=_code(source=SRC), assets=[f"raw.{prices}", prices]
    )

    # Fetched and asked after as any one file is
    assert hashes.fetches[f"raw.{prices}"] == (
        reached_code(root=SRC, entries=("fryer.fetch.http_file",)).code_hash
    )
    reader = reached_code(root=SRC, entries=(build_time_series.__module__,))
    assert hashes.tables[prices].code_hash == reader.code_hash
    assert {
        "fryer.clean.ons_time_series",
        "fryer.clean.ons_periods",
        "fryer.clean.table",
        "fryer.clean.cast",
    } <= set(reader.modules)
    assert not {"fryer.clean.headed", "fryer.clean.headerless"} & set(reader.modules)
    assert not [
        module
        for module in reader.modules
        if module.startswith(("fryer.store", "fryer.fetch", "fryer.run"))
    ]


def test_the_time_series_reader_is_reached_by_no_other_build() -> None:
    # So adding it gave no other dataset a new data id
    for build in (
        build_configured,
        build_zipped,
        build_features,
        build_world_bank,
        build_gho,
        build_sdmx_grouped,
        build_ukhsa,
        build_spreadsheet,
        build_unquoted_header,
        build_publications,
    ):
        reached = reached_code(root=SRC, entries=(build.__module__,))
        assert "fryer.clean.ons_time_series" not in reached.modules


def test_a_govuk_attachment_is_hashed_by_its_own_fetch_and_the_file_reader() -> None:
    graph = load_graph(directory=DATASETS)
    gas = "desnz.gas_consumption_by_region"

    hashes = code_hashes(
        graph=graph, code=_code(source=SRC), assets=[f"raw.{gas}", gas, SALES]
    )

    # Found through its page, then fetched as one file is
    fetch = reached_code(root=SRC, entries=("fryer.fetch.govuk_attachment",))
    assert hashes.fetches[f"raw.{gas}"] == fetch.code_hash
    assert {
        "fryer.fetch.json_pages",
        "fryer.fetch.http_file",
        "fryer.fetch.named_file",
    } <= set(fetch.modules)
    # Read as any file of text is, so the pattern gave no build a new data id
    assert hashes.tables[gas].code_hash == hashes.tables[SALES].code_hash
    assert hashes.tables[gas].code_hash == (
        reached_code(root=SRC, entries=(build_configured.__module__,)).code_hash
    )


def test_the_newest_month_file_is_hashed_by_its_own_fetch_and_the_file_reader() -> None:
    graph = load_graph(directory=DATASETS)
    index = "land_registry.house_price_index_by_area"

    hashes = code_hashes(
        graph=graph, code=_code(source=SRC), assets=[f"raw.{index}", index, SALES]
    )

    # Found by asking after each month's file, then fetched as one file is
    fetch = reached_code(root=SRC, entries=("fryer.fetch.newest_month_file",))
    assert hashes.fetches[f"raw.{index}"] == fetch.code_hash
    assert {
        "fryer.fetch.client",
        "fryer.fetch.named_file",
        "fryer.core.period",
    } <= set(fetch.modules)
    # Read as any file of text is, so the pattern gave no build a new data id
    assert hashes.tables[index].code_hash == hashes.tables[SALES].code_hash
    assert hashes.tables[index].code_hash == (
        reached_code(root=SRC, entries=(build_configured.__module__,)).code_hash
    )


def test_every_config_driven_build_reaches_the_numbering_of_repeated_keys() -> None:
    # So a change to how rows that repeat a key are numbered gives each such
    # table a new data id, whatever its pattern
    for pattern in PATTERNS.values():
        reached = reached_code(root=SRC, entries=(pattern.build.__module__,))
        assert number_repeats.__module__ in reached.modules, pattern


def test_a_new_pattern_is_reached_by_no_build() -> None:
    # Patterns are listed apart from what any build reads, so adding one
    # changes the code hash of no dataset's table
    listed = {"fryer.core.fetch_pattern", "fryer.run.patterns"}
    fetches = {
        "fryer.fetch.govuk_attachment",
        "fryer.fetch.ons_dataset",
        "fryer.fetch.govuk_spreadsheet",
        "fryer.fetch.newest_month_file",
    }
    for build in (
        build_configured,
        build_zipped,
        build_features,
        build_world_bank,
        build_time_series,
        build_gho,
        build_sdmx_grouped,
        build_ukhsa,
        build_spreadsheet,
        build_unquoted_header,
        build_publications,
    ):
        reached = reached_code(root=SRC, entries=(build.__module__,))
        assert not listed & set(reached.modules), build.__module__
        assert not fetches & set(reached.modules), build.__module__


def test_a_govuk_spreadsheet_is_hashed_by_its_own_fetch_and_the_workbook_reader() -> (
    None
):
    graph = load_graph(directory=DATASETS)
    prices = "desnz.petroleum_product_prices_monthly"

    hashes = code_hashes(
        graph=graph, code=_code(source=SRC), assets=[f"raw.{prices}", prices]
    )

    # Found through its page as govuk_attachment finds its file, by the shared
    # choice of a file by its name, then fetched as one file is
    fetch = reached_code(root=SRC, entries=("fryer.fetch.govuk_spreadsheet",))
    assert hashes.fetches[f"raw.{prices}"] == fetch.code_hash
    assert {
        "fryer.fetch.govuk_attachment",
        "fryer.fetch.named_file",
        "fryer.fetch.http_file",
    } <= set(fetch.modules)
    # Read as any workbook is, so the pattern gave no build a new data id
    assert hashes.tables[prices].code_hash == (
        reached_code(root=SRC, entries=(build_spreadsheet.__module__,)).code_hash
    )


def test_the_govuk_spreadsheet_fetch_is_reached_by_no_other_fetch() -> None:
    # It reaches govuk_attachment, never the other way, so adding it gave no
    # other fetch a new code hash
    for pattern in PATTERNS.values():
        if pattern.fetch is govuk_spreadsheet.fetch:
            continue
        reached = reached_code(root=SRC, entries=(pattern.fetch.__module__,))
        assert govuk_spreadsheet.__name__ not in reached.modules, pattern


@pytest.mark.parametrize(
    "asset",
    [
        "nhs_england.ae_attendances_and_emergency_admissions",
        "nhs_england.ambulance_system_indicators",
    ],
    ids=["a key a month", "the newest file of a series"],
)
def test_nhs_englands_tables_are_hashed_by_the_file_fetch_and_build(
    asset: str,
) -> None:
    # Their pages are a listing, which says where each key's file is, so the
    # listing is in neither hash and a change to it rebuilds nothing
    graph = load_graph(directory=DATASETS)

    hashes = code_hashes(
        graph=graph, code=_code(source=SRC), assets=[f"raw.{asset}", asset]
    )

    assert hashes.fetches[f"raw.{asset}"] == (
        reached_code(root=SRC, entries=("fryer.fetch.http_file",)).code_hash
    )
    assert hashes.tables[asset].code_hash == (
        reached_code(root=SRC, entries=(build_configured.__module__,)).code_hash
    )
    # Nor how the names of its files and the ends of their urls are read and
    # checked, as of financial years, nor its workbooks' build
    listing = {
        "fryer.fetch.listing",
        "fryer.fetch.wordpress_pages",
        "fryer.fetch.wordpress_newest",
        "fryer.fetch.wordpress_publications",
        "fryer.core.wordpress_fields",
        "fryer.core.revision_dating",
        "fryer.core.passed_revisions",
        "fryer.fetch.html_links",
        "fryer.fetch.released",
        "fryer.core.release_names",
        "fryer.core.link_suffixes",
        "fryer.core.load",
    }
    for entry in (
        "fryer.fetch.http_file",
        build_configured.__module__,
        build_spreadsheet.__module__,
        build_publications.__module__,
    ):
        reached = reached_code(root=SRC, entries=(entry,)).modules
        assert not listing & set(reached), entry


def test_a_publication_is_hashed_by_the_file_fetch_and_its_own_build() -> None:
    graph = load_graph(directory=DATASETS)
    vte = "nhs_england.vte_risk_assessment"

    hashes = code_hashes(
        graph=graph, code=_code(source=SRC), assets=[f"raw.{vte}", vte]
    )

    # Fetched and asked after as any one file is, so a raw key held is not
    # fetched again for the pattern
    assert hashes.fetches[f"raw.{vte}"] == (
        reached_code(root=SRC, entries=("fryer.fetch.http_file",)).code_hash
    )
    reader = reached_code(root=SRC, entries=(build_publications.__module__,))
    assert hashes.tables[vte].code_hash == reader.code_hash
    # It reads the file as the config-driven build does, or in sections, a
    # key's mark, and its key, so a change to how a key is written moves its
    # hash
    assert SECTION_READERS | KEY_MARK_READERS | {
        "fryer.clean.configured_publications",
        "fryer.core.publications",
        "fryer.clean.headed",
        "fryer.clean.headerless",
        "fryer.clean.table",
    } <= set(reader.modules)
    assert "fryer.clean.configured" not in reader.modules
    assert not [
        module
        for module in reader.modules
        if module.startswith(("fryer.store", "fryer.fetch", "fryer.run"))
    ]


def test_the_reading_of_publications_is_reached_by_no_other_build() -> None:
    # So adding it gave no other dataset a new data id
    for build in (
        build_configured,
        build_zipped,
        build_features,
        build_world_bank,
        build_time_series,
        build_gho,
        build_sdmx_grouped,
        build_ukhsa,
        build_spreadsheet,
        build_unquoted_header,
    ):
        reached = reached_code(root=SRC, entries=(build.__module__,))
        assert not {
            "fryer.clean.configured_publications",
            "fryer.core.publications",
            *KEY_MARK_READERS,
        } & set(reached.modules), build.__module__


def test_a_grouped_zip_is_hashed_by_the_zip_fetch_and_its_own_build() -> None:
    graph = load_graph(directory=DATASETS)
    rates = "bis.effective_exchange_rates"

    hashes = code_hashes(
        graph=graph, code=_code(source=SRC), assets=[f"raw.{rates}", rates]
    )

    # Fetched as any zip is
    assert hashes.fetches[f"raw.{rates}"] == (
        reached_code(root=SRC, entries=("fryer.fetch.http_zip",)).code_hash
    )
    carrying = reached_code(root=SRC, entries=(build_sdmx_grouped.__module__,))
    assert hashes.tables[rates].code_hash == carrying.code_hash
    # It reads and cleans the members as a zip's build does, then carries each
    # group's attributes onto its observations
    assert {
        "fryer.clean.sdmx_grouped",
        "fryer.clean.zipped",
        "fryer.clean.headed",
        "fryer.clean.table",
        "fryer.clean.refuse",
    } <= set(carrying.modules)


def test_the_carrying_of_groups_is_reached_by_no_other_build() -> None:
    # So adding it gave no other dataset a new data id
    for build in (
        build_configured,
        build_zipped,
        build_features,
        build_world_bank,
        build_time_series,
        build_gho,
        build_ukhsa,
        build_spreadsheet,
        build_unquoted_header,
        build_publications,
    ):
        reached = reached_code(root=SRC, entries=(build.__module__,))
        assert "fryer.clean.sdmx_grouped" not in reached.modules


def test_the_ukhsa_reader_is_reached_by_no_other_build() -> None:
    # So adding it gave no other dataset a new data id
    for build in (
        build_configured,
        build_zipped,
        build_features,
        build_world_bank,
        build_time_series,
        build_gho,
        build_sdmx_grouped,
        build_spreadsheet,
        build_unquoted_header,
        build_publications,
    ):
        reached = reached_code(root=SRC, entries=(build.__module__,))
        assert not {"fryer.clean.ukhsa_pages", "fryer.core.ukhsa_page"} & set(
            reached.modules
        )


# The modules only the build of a spreadsheet reaches
SPREADSHEET_READERS = frozenset(
    {
        "fryer.clean.across_sheets",
        "fryer.clean.after_periods",
        "fryer.clean.before_periods",
        "fryer.clean.capped_figures",
        "fryer.clean.group_rows",
        "fryer.clean.keyless_rows",
        "fryer.clean.month_periods",
        "fryer.clean.period_cells",
        "fryer.clean.quarter_cells",
        "fryer.clean.rolling_periods",
        "fryer.clean.rows_elsewhere",
        "fryer.core.days",
        "fryer.core.quarter_cells",
        "fryer.core.sheet_set",
    }
)
# The modules the build of a spreadsheet shares with that of publications,
# whose file in sections may be on a workbook's sheet: how a workbook is
# opened and its sheet's cells read, its table's header past the blank cells
# its source names, and the cells fastexcel reads otherwise than the file
# means found, a number a format shows as a cap among them
SHEET_READERS = frozenset(
    {
        "fryer.clean.cap_formats",
        "fryer.core.capped_figures",
        "fryer.clean.sheet_table",
        "fryer.core.header_blanks",
        "fryer.clean.sheet_cells",
        "fryer.clean.unread_cells",
        "fryer.clean.ods_unread",
        "fryer.clean.xls_unread",
        "fryer.core.workbook",
        "fryer.core.xls_records",
    }
)
# The modules the build of a spreadsheet shares with that of publications,
# which reads a file in sections: how a figure written as text is read, and
# what it reads of a period's name, a note's brackets, a period's marks and a
# part year
FIGURE_READERS = frozenset(
    {
        "fryer.clean.figure_cells",
        "fryer.clean.figures",
        "fryer.clean.sheet_periods",
        "fryer.core.part_years",
        "fryer.core.period_marks",
        "fryer.core.sheet_layout",
    }
)
# The modules of the config-driven builds that only the build of
# publications reaches, which read a file in sections
SECTION_READERS = frozenset({"fryer.clean.sections", "fryer.core.sections"})
# And those that read a key less the mark its source says it may end with
KEY_MARK_READERS = frozenset({"fryer.clean.key_marks", "fryer.core.key_marks"})


def test_a_spreadsheet_is_hashed_by_the_file_fetch_and_its_own_reader(
    tmp_path: Path,
) -> None:
    # No dataset declares one yet, so a synthetic declaration stands for it
    visits = "example.visits"
    graph = _graph(tmp_path=tmp_path, text=SPREADSHEET, name=visits)

    hashes = code_hashes(
        graph=graph, code=_code(source=SRC), assets=[f"raw.{visits}", visits]
    )

    # Fetched and asked after as any one file is
    assert hashes.fetches[f"raw.{visits}"] == (
        reached_code(root=SRC, entries=("fryer.fetch.http_file",)).code_hash
    )
    reader = reached_code(root=SRC, entries=(build_spreadsheet.__module__,))
    assert hashes.tables[visits].code_hash == reader.code_hash
    assert SPREADSHEET_READERS | SHEET_READERS | FIGURE_READERS | {
        "fryer.clean.configured_spreadsheet",
        "fryer.clean.table",
        "fryer.clean.cast",
    } <= set(reader.modules)
    assert not {"fryer.clean.headed", "fryer.clean.headerless"} & set(reader.modules)
    assert not [
        module
        for module in reader.modules
        if module.startswith(("fryer.store", "fryer.fetch", "fryer.run"))
    ]


def test_an_ons_dataset_is_hashed_by_its_own_fetch_and_the_spreadsheet_reader(
    tmp_path: Path,
) -> None:
    flights = "ons.uk_flights"
    visits = "example.visits"
    folder = tmp_path / "datasets"
    shutil.copytree(DATASETS, folder)
    (folder / f"{visits}.toml").write_text(SPREADSHEET, encoding="utf-8")

    hashes = code_hashes(
        graph=load_graph(directory=folder),
        code=_code(source=SRC),
        assets=[f"raw.{flights}", flights, visits],
    )

    # Found through its page, then fetched as one file is
    fetch = reached_code(root=SRC, entries=("fryer.fetch.ons_dataset",))
    assert hashes.fetches[f"raw.{flights}"] == fetch.code_hash
    assert {
        "fryer.fetch.html_links",
        "fryer.fetch.named_file",
        "fryer.fetch.read_page",
    } <= set(fetch.modules)
    # Sharing how a file is chosen by its name, not the GOV.UK pattern
    assert "fryer.fetch.govuk_attachment" not in fetch.modules
    # Read as any workbook is, so the pattern gave no build a new data id
    assert hashes.tables[flights].code_hash == hashes.tables[visits].code_hash
    assert hashes.tables[flights].code_hash == (
        reached_code(root=SRC, entries=(build_spreadsheet.__module__,)).code_hash
    )


def test_the_spreadsheet_reader_is_reached_by_no_other_build() -> None:
    # So adding it gave no other dataset a new data id
    for build in (
        build_configured,
        build_zipped,
        build_features,
        build_world_bank,
        build_time_series,
        build_gho,
        build_sdmx_grouped,
        build_ukhsa,
        build_unquoted_header,
        build_publications,
    ):
        reached = reached_code(root=SRC, entries=(build.__module__,))
        assert not SPREADSHEET_READERS & set(reached.modules)


def test_the_reading_of_figures_is_reached_by_spreadsheets_and_publications_alone() -> (
    None
):
    # So the sections a file of publications holds read their figures, and a
    # workbook's sheet, as a spreadsheet's are read, and no other dataset has a
    # new data id
    shared = FIGURE_READERS | SHEET_READERS
    for build in (build_spreadsheet, build_publications):
        reached = reached_code(root=SRC, entries=(build.__module__,))
        assert set(reached.modules) >= shared, build.__module__
    for build in (
        build_configured,
        build_zipped,
        build_features,
        build_world_bank,
        build_time_series,
        build_gho,
        build_sdmx_grouped,
        build_ukhsa,
        build_unquoted_header,
    ):
        reached = reached_code(root=SRC, entries=(build.__module__,))
        assert not shared & set(reached.modules), build.__module__


def test_the_reading_of_sections_is_reached_by_no_other_build() -> None:
    # So adding it gave no other config-driven build a new data id
    for build in (
        build_configured,
        build_zipped,
        build_features,
        build_world_bank,
        build_time_series,
        build_gho,
        build_sdmx_grouped,
        build_ukhsa,
        build_spreadsheet,
        build_unquoted_header,
    ):
        reached = reached_code(root=SRC, entries=(build.__module__,))
        assert not SECTION_READERS & set(reached.modules), build.__module__


def test_the_params_of_sections_are_reached_where_a_declaration_is_checked() -> None:
    # fryer.core.fetch_pattern checks them as a declaration loads, so the
    # report of price paid by year, whose build loads declarations through
    # fryer.read, reaches them, and a change to them moves its hash too, but
    # not the reader
    reached = reached_code(root=SRC, entries=("fryer.report.price_paid",)).modules

    assert {"fryer.core.fetch_pattern", "fryer.core.sections"} <= set(reached)
    assert "fryer.clean.sections" not in reached


def test_the_param_of_a_keys_mark_is_reached_where_a_declaration_is_checked() -> None:
    # As the params of sections are, and not its reader
    reached = reached_code(root=SRC, entries=("fryer.report.price_paid",)).modules

    assert "fryer.core.key_marks" in reached
    assert "fryer.clean.key_marks" not in reached


def test_the_params_of_sheets_are_reached_where_a_declaration_is_checked() -> None:
    # As the params of sections are, and not the reader across sheets
    reached = reached_code(root=SRC, entries=("fryer.report.price_paid",)).modules

    assert "fryer.core.sheet_set" in reached
    assert "fryer.clean.across_sheets" not in reached


def test_the_params_of_quarters_are_reached_where_a_declaration_is_checked() -> None:
    # As the params of sections are, and not their reader
    reached = reached_code(root=SRC, entries=("fryer.report.price_paid",)).modules

    assert "fryer.core.quarter_cells" in reached
    assert "fryer.clean.quarter_cells" not in reached


def test_an_unquoted_header_zip_is_hashed_by_the_zip_fetch_and_its_own_build() -> None:
    graph = load_graph(directory=DATASETS)
    debt = "bis.debt_securities_statistics"

    hashes = code_hashes(
        graph=graph, code=_code(source=SRC), assets=[f"raw.{debt}", debt]
    )

    # Fetched as any zip is
    assert hashes.fetches[f"raw.{debt}"] == (
        reached_code(root=SRC, entries=("fryer.fetch.http_zip",)).code_hash
    )
    reader = reached_code(root=SRC, entries=(build_unquoted_header.__module__,))
    assert hashes.tables[debt].code_hash == reader.code_hash
    # It checks the header as written, then copies, cleans and slices the
    # members as a zip's build does
    assert {
        "fryer.clean.unquoted_header",
        "fryer.core.written_header",
        "fryer.clean.zipped",
        "fryer.clean.written",
        "fryer.clean.table",
    } <= set(reader.modules)


def test_the_unquoted_header_reader_is_reached_by_no_other_build() -> None:
    # So a change to how the header is checked as written moves this build's
    # code hash alone, not those of the zips read by their header as CSV
    for build in (
        build_configured,
        build_zipped,
        build_features,
        build_world_bank,
        build_time_series,
        build_gho,
        build_sdmx_grouped,
        build_ukhsa,
        build_spreadsheet,
        build_publications,
    ):
        reached = reached_code(root=SRC, entries=(build.__module__,))
        assert not {"fryer.clean.unquoted_header", "fryer.core.written_header"} & (
            set(reached.modules)
        )

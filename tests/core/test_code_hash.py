import hashlib
from importlib.machinery import EXTENSION_SUFFIXES
from pathlib import Path

import pytest

from fryer.core.code_hash import (
    CodeHashError,
    CodeReader,
    ReachedCode,
    reached_code,
)

BUILD = "fryer.derive.sales"
SALES = "fryer/derive/sales.py"
TEXT = "fryer/clean/text.py"
UNUSED = "fryer/clean/unused.py"
TEXT_LOWER = """\
def tidy(value):
    return value.strip().lower()
"""
FILES = {
    "fryer/__init__.py": "",
    "fryer/derive/__init__.py": "",
    SALES: '''\
"""Sales, cleaned and summed by area."""

import polars

from fryer.clean.text import tidy


def by_area(sales):
    """Sum the sales of each area."""
    # Areas are tidied first, so that "N1 " and "N1" are one area
    return {tidy(area): total for area, total in sales}
''',
    "fryer/clean/__init__.py": "",
    TEXT: """\
def tidy(value):
    return value.strip().upper()
""",
    UNUSED: """\
def shout(value):
    return value.upper() + "!"
""",
}

# A package each Python must dump as PINNED_DUMP: without its docstrings, its
# imports as 3.14 dumps them, without the is_lazy 3.15 adds, each ctx=Load()
# kept, as 3.15 leaves it out, and each empty list left out, as 3.14 does
PINNED = '''\
"""Dropped, as a module's docstring is."""

import polars as pl
from polars import col


def total(frame):
    """Dropped, as a function's docstring is."""
    rows = []
    return frame.sum(), rows
'''
PINNED_DUMP = (
    "Module(body=["
    "Import(names=[alias(name='polars', asname='pl')]), "
    "ImportFrom(module='polars', names=[alias(name='col')], level=0), "
    "FunctionDef(name='total', args=arguments(args=[arg(arg='frame')]), body=["
    "Assign(targets=[Name(id='rows', ctx=Store())], value=List(ctx=Load())), "
    "Return(value=Tuple(elts=["
    "Call(func=Attribute(value=Name(id='frame', ctx=Load()), attr='sum',"
    " ctx=Load())), "
    "Name(id='rows', ctx=Load())], ctx=Load()))])])"
)


def _write(*, root: Path, files: dict[str, str]) -> Path:
    for name, source in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(source, encoding="utf-8")
    return root


def _reached(*, root: Path, files: dict[str, str]) -> ReachedCode:
    return reached_code(root=_write(root=root, files=files), entries=(BUILD,))


def _hash(*, root: Path, files: dict[str, str]) -> str:
    return _reached(root=root, files=files).code_hash


def _changed(*, name: str, old: str, new: str) -> dict[str, str]:
    assert old in FILES[name]
    return {**FILES, name: FILES[name].replace(old, new, 1)}


def test_the_build_and_what_it_imports_are_followed(tmp_path: Path) -> None:
    reached = _reached(root=tmp_path, files=FILES)

    assert reached.modules == (
        "fryer",
        "fryer.clean",
        "fryer.clean.text",
        "fryer.derive",
        "fryer.derive.sales",
    )


@pytest.mark.parametrize(
    ("name", "old", "new"),
    [
        (SALES, "    # Areas are tidied first", "    # Tidied first"),
        (SALES, '"""Sum the sales of each area."""', '"""Add up each area."""'),
        (SALES, '"""Sales, cleaned and summed by area."""\n\n', ""),
        (
            SALES,
            "    return {tidy(area): total for area, total in sales}",
            (
                "    return {\n        tidy(area): total\n"
                "        for (area, total) in sales\n    }"
            ),
        ),
        (TEXT, "value.strip().upper()", "(value.strip()  .upper())"),
        (UNUSED, 'value.upper() + "!"', 'value.lower() + "?"'),
    ],
    ids=[
        "a comment",
        "a docstring",
        "a module docstring",
        "a reformat",
        "a reformat of what it imports",
        "a module nothing imports",
    ],
)
def test_what_cannot_change_the_output_keeps_the_hash(
    tmp_path: Path, name: str, old: str, new: str
) -> None:
    before = _hash(root=tmp_path / "before", files=FILES)
    after = _hash(root=tmp_path / "after", files=_changed(name=name, old=old, new=new))

    assert after == before


@pytest.mark.parametrize(
    ("name", "old", "new"),
    [
        (SALES, "total for area", "total * 2 for area"),
        (SALES, "for area, total in sales", "for area, total in sales if total"),
        (SALES, "def by_area(sales):", "def by_area(rows):\n    sales = rows"),
        (TEXT, "value.strip().upper()", "value.strip().lower()"),
        (TEXT, "def tidy(value):", "def tidy(value, /):"),
        (TEXT, "value.strip()", 'value.strip(" ")'),
        (SALES, "def by_area(sales):", "@staticmethod\ndef by_area(sales):"),
        (SALES, "def by_area(sales):", "def by_area(sales=()):"),
        (SALES, "def by_area(sales):", "def by_area(sales: list):"),
    ],
    ids=[
        "the arithmetic",
        "a condition",
        "a name",
        "what it imports",
        "a signature",
        "a string constant",
        "a decorator",
        "a default",
        "an annotation",
    ],
)
def test_a_change_of_logic_changes_the_hash(
    tmp_path: Path, name: str, old: str, new: str
) -> None:
    before = _hash(root=tmp_path / "before", files=FILES)
    after = _hash(root=tmp_path / "after", files=_changed(name=name, old=old, new=new))

    assert after != before


@pytest.mark.parametrize(
    "statement",
    [
        "from fryer.clean import text",
        "from ..clean import text",
        "from ..clean.text import tidy",
        "import fryer.clean.text",
    ],
)
def test_every_way_of_importing_is_followed(tmp_path: Path, statement: str) -> None:
    files = _changed(name=SALES, old="from fryer.clean.text import tidy", new=statement)

    assert "fryer.clean.text" in _reached(root=tmp_path, files=files).modules


def test_an_import_inside_a_function_is_followed(tmp_path: Path) -> None:
    files = _changed(
        name=SALES,
        old='    """Sum the sales of each area."""\n',
        new=(
            '    """Sum the sales of each area."""\n'
            "    from fryer.clean import unused\n"
        ),
    )

    assert "fryer.clean.unused" in _reached(root=tmp_path, files=files).modules


def test_a_module_of_the_same_package_is_followed(tmp_path: Path) -> None:
    files = {
        **FILES,
        "fryer/derive/__init__.py": "from . import sales\n",
    }

    reached = reached_code(
        root=_write(root=tmp_path, files=files), entries=("fryer.derive",)
    )

    assert "fryer.derive.sales" in reached.modules


def test_a_module_that_does_not_exist_is_refused(tmp_path: Path) -> None:
    files = _changed(
        name=TEXT, old="def tidy", new="from fryer.clean.gone import x\n\n\ndef tidy"
    )

    with pytest.raises(CodeHashError) as raised:
        _reached(root=tmp_path, files=files)

    assert "fryer.clean.gone is not a module in fryer" in str(raised.value)


def test_an_entry_outside_fryer_is_refused(tmp_path: Path) -> None:
    root = _write(root=tmp_path, files=FILES)

    with pytest.raises(CodeHashError) as raised:
        reached_code(root=root, entries=("other.derive",))

    assert "other.derive is not a module in fryer" in str(raised.value)


@pytest.mark.parametrize(
    ("statement", "used"),
    [
        ("import importlib", "importlib"),
        ("from importlib import import_module", "importlib"),
        ("import importlib.util", "importlib"),
        ("import pkgutil", "pkgutil"),
        ("import runpy", "runpy"),
        ("import builtins", "builtins"),
        ("import inspect", "inspect"),
        ("tidy = __import__('fryer.clean.text')", "__import__"),
        ("exec('import fryer.clean.unused')", "exec"),
        ("eval('1')", "eval"),
        ("compile('1', 'x', 'eval')", "compile"),
        ("TITLE = __doc__", "__doc__"),
        ("TITLE = tidy.__doc__", "__doc__"),
        ("import sys\nloaded = sys.modules", "sys.modules"),
        ("import sys\nloaded = sys.modules.get", "sys.modules"),
        ("import sys as system\nloaded = system.modules", "sys.modules"),
        ("from sys import modules", "sys.modules"),
        ("from sys import modules as loaded", "sys.modules"),
        ("from sys import *", "sys.modules"),
        ("from os import sys as system\nloaded = system.modules", "sys.modules"),
        ("import os\nloaded = os.sys.modules", "sys.modules"),
        ("import os.path as where\nloaded = where.sys.modules", "sys.modules"),
        ("from os.sys import modules", "sys.modules"),
        ("here = __file__", "__file__"),
        ("found = __path__", "__path__"),
        ("load = __builtins__", "__builtins__"),
        ("load = __loader__", "__loader__"),
        ("load = __spec__", "__spec__"),
        ("code = tidy.__code__", "__code__"),
        ("names = tidy.__dict__", "__dict__"),
    ],
)
def test_what_the_hash_cannot_follow_is_refused(
    tmp_path: Path, statement: str, used: str
) -> None:
    files = _changed(name=TEXT, old="def tidy", new=f"{statement}\n\n\ndef tidy")

    with pytest.raises(CodeHashError) as raised:
        _reached(root=tmp_path, files=files)

    assert (
        f"fryer.clean.text uses {used}, which the code hash cannot follow, so"
        " builds may not use it"
    ) in str(raised.value)


def test_what_else_sys_offers_is_allowed(tmp_path: Path) -> None:
    statement = "import sys as system\nfrom sys import maxsize\nSIZE = system.maxsize"
    files = _changed(name=TEXT, old="def tidy", new=f"{statement}\n\n\ndef tidy")

    assert "fryer.clean.text" in _reached(root=tmp_path, files=files).modules


def test_a_star_import_from_fryer_is_refused(tmp_path: Path) -> None:
    files = _changed(
        name=SALES,
        old="from fryer.clean.text import tidy",
        new="from fryer.clean.text import *",
    )

    with pytest.raises(CodeHashError) as raised:
        _reached(root=tmp_path, files=files)

    assert (
        "fryer.derive.sales imports * from fryer.clean.text; name what it uses instead"
    ) in str(raised.value)


@pytest.mark.parametrize(
    ("statement", "use"),
    [
        ("import fryer.clean", "fryer.clean.text.tidy"),
        ("import fryer.clean as clean", "clean.text.tidy"),
        ("from fryer import clean", "clean.text.tidy"),
    ],
)
def test_a_module_reached_as_an_attribute_is_followed(
    tmp_path: Path, statement: str, use: str
) -> None:
    files = _changed(
        name=SALES,
        old="from fryer.clean.text import tidy",
        new=f"{statement}\n\ntidy = {use}",
    )

    assert "fryer.clean.text" in _reached(root=tmp_path, files=files).modules


def test_a_change_reached_as_an_attribute_changes_the_hash(tmp_path: Path) -> None:
    files = _changed(
        name=SALES,
        old="from fryer.clean.text import tidy",
        new="import fryer.clean\n\ntidy = fryer.clean.text.tidy",
    )
    changed = {**files, TEXT: TEXT_LOWER}

    assert _hash(root=tmp_path / "before", files=files) != _hash(
        root=tmp_path / "after", files=changed
    )


def test_a_module_beside_a_package_of_its_name_is_refused(tmp_path: Path) -> None:
    files = {**FILES, "fryer/clean/text/__init__.py": "X = 1\n"}

    with pytest.raises(CodeHashError) as raised:
        _reached(root=tmp_path, files=files)

    assert "fryer.clean.text is both a module and a package; keep one" in str(
        raised.value
    )


def test_a_package_without_init_is_refused(tmp_path: Path) -> None:
    files = {
        key: value for key, value in FILES.items() if key != "fryer/clean/__init__.py"
    }

    with pytest.raises(CodeHashError) as raised:
        _reached(root=tmp_path, files=files)

    assert "fryer.clean is a package without __init__.py; add one" in str(raised.value)


def test_a_syntax_error_is_refused_by_module(tmp_path: Path) -> None:
    files = {**FILES, TEXT: "def tidy(value:\n"}

    with pytest.raises(CodeHashError) as raised:
        _reached(root=tmp_path, files=files)

    assert "fryer.clean.text cannot be read as Python" in str(raised.value)


def test_a_byte_order_mark_is_read_as_python_reads_it(tmp_path: Path) -> None:
    files = {**FILES, TEXT: "\ufeff" + FILES[TEXT]}

    assert "fryer.clean.text" in _reached(root=tmp_path, files=files).modules


def test_a_circular_import_ends(tmp_path: Path) -> None:
    files = _changed(
        name=TEXT, old="def tidy", new="from fryer.derive import sales\n\n\ndef tidy"
    )

    assert "fryer.derive.sales" in _reached(root=tmp_path, files=files).modules


def test_several_entries_reach_what_each_reaches(tmp_path: Path) -> None:
    root = _write(root=tmp_path, files=FILES)

    reached = reached_code(root=root, entries=(BUILD, "fryer.clean.unused"))

    assert {"fryer.clean.text", "fryer.clean.unused"} <= set(reached.modules)


def test_a_reader_reads_each_module_once_however_many_entries_reach_it(
    tmp_path: Path,
) -> None:
    # A plan follows many entries that reach the same modules, so what one
    # reader read for one entry is what it hashes for the next, and an entry
    # asked for again is not followed again; a new reader reads them anew
    root = _write(root=tmp_path, files=FILES)
    text = "fryer.clean.text"
    build = reached_code(root=root, entries=(BUILD,))
    alone = reached_code(root=root, entries=(text,))
    reader = CodeReader(root=root)
    first = reader.reached(entries=(BUILD,))
    _write(root=root, files={TEXT: TEXT_LOWER})

    assert first == build
    assert reader.reached(entries=(text,)) == alone
    assert reader.reached(entries=(BUILD,)) is first
    assert reached_code(root=root, entries=(text,)) != alone


def test_fryer_itself_is_followed_from_its_own_source() -> None:
    root = Path(__file__).parents[2] / "src"

    reached = reached_code(root=root, entries=("fryer.core.keys",))

    assert "fryer.core.period" in reached.modules
    assert not any(module.startswith("fryer.store") for module in reached.modules)


@pytest.mark.parametrize(
    "name",
    ["fryer/derive/areas.csv", "fryer/derive/data/areas.csv"],
    ids=["beside the build", "in a plain folder"],
)
def test_a_file_a_build_may_read_is_hashed(tmp_path: Path, name: str) -> None:
    before = {**FILES, name: "N1,Islington\n"}
    after = {**FILES, name: "N1,Camden\n"}

    reached = _reached(root=tmp_path / "before", files=before)

    assert reached.files == (name,)
    assert reached.code_hash != _hash(root=tmp_path / "after", files=after)


def test_a_file_in_a_package_nothing_reaches_is_not_hashed(tmp_path: Path) -> None:
    files = {
        **FILES,
        "fryer/other/__init__.py": "",
        "fryer/other/areas.csv": "N1,Islington\n",
        "fryer/derive/__pycache__/sales.cpython-314.pyc": "compiled",
    }

    assert _reached(root=tmp_path, files=files).files == ()


def test_what_marimo_keeps_beside_a_notebook_is_not_hashed(tmp_path: Path) -> None:
    # Exporting a notebook writes its outputs there, which git ignores
    kept = {**FILES, "fryer/derive/__marimo__/session/sales.py.json": "{}"}

    reached = _reached(root=tmp_path / "kept", files=kept)

    assert reached.files == ()
    assert reached.code_hash == _hash(root=tmp_path / "none", files=FILES)


def test_a_class_docstring_changes_the_hash(tmp_path: Path) -> None:
    # pydantic writes a model's docstring into its schema
    model = 'class Row:\n    """Price paid."""\n\n    price: int\n'
    before = {**FILES, TEXT: FILES[TEXT] + "\n\n" + model}
    after = {**FILES, TEXT: before[TEXT].replace("Price paid.", "Sales.", 1)}

    assert _hash(root=tmp_path / "before", files=before) != _hash(
        root=tmp_path / "after", files=after
    )


def test_a_compiled_extension_beside_a_module_is_refused(tmp_path: Path) -> None:
    files = {**FILES, f"fryer/clean/text{EXTENSION_SUFFIXES[0]}": ""}

    with pytest.raises(CodeHashError) as raised:
        _reached(root=tmp_path, files=files)

    assert (
        "fryer.clean.text has a compiled extension beside its source; remove it"
    ) in str(raised.value)


def test_each_python_dumps_a_module_as_pinned(tmp_path: Path) -> None:
    # Every code hash is made of such text, so a change in how a Python dumps
    # a tree fails here, not first in a golden, where every code hash moves
    root = _write(root=tmp_path, files={"fryer/__init__.py": PINNED})

    reached = reached_code(root=root, entries=("fryer",))

    pinned = hashlib.sha256(f"fryer\n{PINNED_DUMP}\n".encode()).hexdigest()
    assert reached.code_hash == pinned, "this dump moves every code hash"

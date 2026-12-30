import ast
import hashlib
from collections import defaultdict
from dataclasses import dataclass, field
from enum import StrEnum, auto
from importlib.machinery import EXTENSION_SUFFIXES
from pathlib import Path

from pydantic import Field

from fryer.core.frozen import FrozenModel

# Only fryer's own code is followed; other packages are in the environment hash
PACKAGE = "fryer"


class NotCode(StrEnum):
    # Folders of what tools write beside code, not code. marimo keeps a
    # notebook's outputs there, which git ignores, so hashed, a notebook
    # exported would change the hash of a tree git calls clean
    PYCACHE = "__pycache__"
    MARIMO = "__marimo__"


class RefusedModule(StrEnum):
    # Each imports or runs code by a name built at run time, or reads source and
    # docstrings, which no reading of the source can follow
    IMPORTLIB = auto()
    PKGUTIL = auto()
    RUNPY = auto()
    BUILTINS = auto()
    INSPECT = auto()


class RefusedName(StrEnum):
    IMPORT = "__import__"
    EXEC = auto()
    EVAL = auto()
    COMPILE = auto()
    # Docstrings are left out of the hash, so reading one as a value is refused
    DOC = "__doc__"
    # What a module knows of how it was loaded, which could load or read
    # something else than the files the hash reads
    BUILTINS = "__builtins__"
    LOADER = "__loader__"
    SPEC = "__spec__"
    FILE = "__file__"
    PATH = "__path__"
    CODE = "__code__"
    DICT = "__dict__"


# A module's table of every loaded module, by name. Refused wherever it is
# written as names and attributes, sys under any name it is imported as or
# from: sys.modules, s.modules after import sys as s or from os import sys as
# s, and os.sys.modules. Reached through a value, as getattr(sys, "modules")
# reaches it, it is not seen, as no reading of the source follows values
SYS_MODULES = "sys.modules"

# The field 3.15 adds to each import, true only for a lazy import, which 3.14
# cannot parse
IS_LAZY = "is_lazy"


class CodeHashError(Exception):
    pass


class ReachedCode(FrozenModel):
    # SHA-256 of every module reached, each by name and by its tree without
    # docstrings or positions, so a comment or a reformat changes nothing
    code_hash: str = Field(min_length=64, max_length=64)
    # By name, so a person can see what was followed
    modules: tuple[str, ...]
    # Other files in a reached package, such as a mapping kept beside a build,
    # by path within the root; a build may read them, so they are hashed too
    files: tuple[str, ...]


def reached_code(*, root: Path, entries: tuple[str, ...]) -> ReachedCode:
    # root holds the fryer package, read as source and never imported
    return CodeReader(root=root).reached(entries=entries)


class ModuleRead(FrozenModel):
    # What one module's source says, as each entry that reaches it hashes it
    dump: str
    # Its fryer imports, and their packages, in the order they are followed
    imports: tuple[str, ...]
    # A package's other files, such as a mapping kept beside a build
    files: tuple[Path, ...]


@dataclass(kw_only=True)
class CodeReader:
    # Entries followed together, as a plan follows each asset's, reach mostly
    # the same modules, so each module of root is read once and each entry
    # followed once, however many ask. Kept no longer than its maker keeps
    # it, so a later plan reads the files as they are then
    root: Path
    _read: dict[str, ModuleRead] = field(default_factory=dict, init=False)
    _reached: dict[tuple[str, ...], ReachedCode] = field(
        default_factory=dict, init=False
    )

    def reached(self, *, entries: tuple[str, ...]) -> ReachedCode:
        if entries not in self._reached:
            self._reached[entries] = self._follow(entries=entries)
        return self._reached[entries]

    def _follow(self, *, entries: tuple[str, ...]) -> ReachedCode:
        followed: dict[str, ModuleRead] = {}
        waiting = [each for entry in entries for each in _with_parents(module=entry)]
        while waiting:
            module = waiting.pop()
            if module in followed:
                continue
            read = self._module(module=module)
            followed[module] = read
            waiting += read.imports
        files = sorted({path for read in followed.values() for path in read.files})
        digest = hashlib.sha256()
        for module in sorted(followed):
            digest.update(f"{module}\n{followed[module].dump}\n".encode())
        for path in files:
            content = hashlib.sha256(path.read_bytes()).hexdigest()
            digest.update(f"{path.relative_to(self.root)}\n{content}\n".encode())
        return ReachedCode(
            code_hash=digest.hexdigest(),
            modules=tuple(sorted(followed)),
            files=tuple(str(path.relative_to(self.root)) for path in files),
        )

    def _module(self, *, module: str) -> ModuleRead:
        if module not in self._read:
            tree = _parse(root=self.root, module=module)
            imports = _imports(root=self.root, module=module, tree=tree)
            self._read[module] = ModuleRead(
                # Once its imports are read, as it drops the docstrings
                dump=_dump(tree=tree),
                imports=tuple(imports),
                files=tuple(
                    _data_files(directory=self.root.joinpath(*module.split(".")))
                    if _is_package(root=self.root, module=module)
                    else ()
                ),
            )
        return self._read[module]


def _data_files(*, directory: Path) -> list[Path]:
    # Down into plain folders, such as data/, but not into packages, which are
    # hashed only when reached, nor into what tools write beside code
    found: list[Path] = []
    for path in sorted(directory.iterdir()):
        if path.is_file() and path.suffix != ".py":
            found.append(path)
        elif (
            path.is_dir()
            and path.name not in NotCode
            and not (path / "__init__.py").is_file()
        ):
            found += _data_files(directory=path)
    return found


def _parse(*, root: Path, module: str) -> ast.Module:
    path = _path(root=root, module=module)
    try:
        # Bytes, so a byte order mark or a coding line is read as import reads it
        return ast.parse(path.read_bytes(), filename=str(path))
    except (OSError, SyntaxError, ValueError) as error:
        msg = f"{module} cannot be read as Python: {error}"
        raise CodeHashError(msg) from error


def _path(*, root: Path, module: str) -> Path:
    parts = module.split(".")
    if parts[0] != PACKAGE:
        msg = f"{module} is not a module in {PACKAGE}"
        raise CodeHashError(msg)
    base = root.joinpath(*parts)
    # Import prefers a compiled extension to the source the hash would read
    if any(
        Path(f"{place}{suffix}").exists()
        for place in (base, base / "__init__")
        for suffix in EXTENSION_SUFFIXES
    ):
        msg = f"{module} has a compiled extension beside its source; remove it"
        raise CodeHashError(msg)
    found = [
        path
        for path in (base.with_suffix(".py"), base / "__init__.py")
        if path.is_file()
    ]
    if len(found) > 1:
        msg = f"{module} is both a module and a package; keep one"
        raise CodeHashError(msg)
    if found:
        return found[0]
    if base.is_dir():
        msg = f"{module} is a package without __init__.py; add one"
        raise CodeHashError(msg)
    msg = f"{module} is not a module in {PACKAGE}"
    raise CodeHashError(msg)


def _is_package(*, root: Path, module: str) -> bool:
    return (root.joinpath(*module.split(".")) / "__init__.py").is_file()


def _is_module(*, root: Path, module: str) -> bool:
    base = root.joinpath(*module.split("."))
    return base.with_suffix(".py").is_file() or (base / "__init__.py").is_file()


def _with_parents(*, module: str) -> list[str]:
    # Importing a module runs every package above it
    parts = module.split(".")
    return [".".join(parts[:end]) for end in range(1, len(parts) + 1)]


def _imports(*, root: Path, module: str, tree: ast.Module) -> list[str]:
    package = (
        module if _is_package(root=root, module=module) else module.rpartition(".")[0]
    )
    # The fryer modules each local name stands for, to follow attributes such as
    # fryer.clean.text.tidy, which reach a module no import statement names
    bound: dict[str, str] = {}
    # What each local name an import binds may stand for, fryer's or not, so
    # sys.modules is found under any name
    imported: defaultdict[str, set[str]] = defaultdict(set)
    found: list[str] = []
    # Every import is followed, even one made only for type checking: the hash
    # may say code changed when it could not, never the other way round
    for node in ast.walk(tree):
        _refuse_dynamic(module=module, node=node)
        match node:
            case ast.Import():
                for alias in node.names:
                    found.append(alias.name)
                    if alias.asname is None:
                        top = alias.name.partition(".")[0]
                        bound[top] = top
                        imported[top].add(top)
                    else:
                        bound[alias.asname] = alias.name
                        imported[alias.asname].add(alias.name)
            case ast.ImportFrom():
                base = _absolute(package=package, node=node)
                _refuse_star(module=module, base=base, node=node)
                found.append(base)
                for alias in node.names:
                    # A name imported from a package may be a module of its own
                    full = f"{base}.{alias.name}"
                    imported[alias.asname or alias.name].add(full)
                    if _first_party(name=full) and _is_module(root=root, module=full):
                        found.append(full)
                        bound[alias.asname or alias.name] = full
            case _:
                pass
    _refuse_sys_modules(module=module, tree=tree, imported=imported)
    found += _attributes(root=root, tree=tree, bound=bound)
    return [
        each
        for name in found
        if _first_party(name=name)
        for each in _with_parents(module=name)
    ]


def _attributes(*, root: Path, tree: ast.Module, bound: dict[str, str]) -> list[str]:
    found: list[str] = []
    for node in ast.walk(tree):
        chain = _chain(node=node)
        if chain is None or chain[0] not in bound:
            continue
        parts = [*bound[chain[0]].split("."), *chain[1:]]
        found += [
            name
            for end in range(1, len(parts) + 1)
            if _is_module(root=root, module=(name := ".".join(parts[:end])))
        ]
    return found


def _chain(*, node: ast.AST) -> list[str] | None:
    # a.b.c as ["a", "b", "c"], for an attribute chain that starts at a name
    names: list[str] = []
    while isinstance(node, ast.Attribute):
        names.append(node.attr)
        node = node.value
    if not (names and isinstance(node, ast.Name)):
        return None
    return [node.id, *reversed(names)]


def _first_party(*, name: str) -> bool:
    return name.partition(".")[0] == PACKAGE


def _absolute(*, package: str, node: ast.ImportFrom) -> str:
    # One dot is the module's own package, each further dot the one above
    parts = package.split(".")[: len(package.split(".")) - node.level + 1]
    if node.level == 0:
        parts = []
    if node.module is not None:
        parts.append(node.module)
    return ".".join(parts)


def _refuse_star(*, module: str, base: str, node: ast.ImportFrom) -> None:
    # A star import loads whatever __all__ names, which the hash would not follow
    if _first_party(name=base) and any(alias.name == "*" for alias in node.names):
        msg = f"{module} imports * from {base}; name what it uses instead"
        raise CodeHashError(msg)


def _refuse_dynamic(*, module: str, node: ast.AST) -> None:
    match node:
        case ast.Import(names=names):
            used = [alias.name.partition(".")[0] for alias in names]
        case ast.ImportFrom(module=imported, level=0) if imported is not None:
            used = [imported.partition(".")[0]]
            # A star import from sys binds modules as well as naming it would
            if imported == "sys" and any(
                alias.name in {"modules", "*"} for alias in node.names
            ):
                used.append(SYS_MODULES)
        case ast.Name(id=name) | ast.Attribute(attr=name):
            used = [name]
        case _:
            return
    refused = [
        name
        for name in used
        if name in RefusedModule or name in RefusedName or name == SYS_MODULES
    ]
    if refused:
        _refuse(module=module, used=refused[0])


def _refuse_sys_modules(
    *, module: str, tree: ast.Module, imported: dict[str, set[str]]
) -> None:
    # Once every import is seen, so sys.modules is caught under the name sys
    # is imported as, such as s.modules after import sys as s, and reached
    # through another module, as os.sys.modules is. A name is also read as
    # itself, as a parameter named sys may be sys
    reached = [target.split(".") for targets in imported.values() for target in targets]
    for node in ast.walk(tree):
        chain = _chain(node=node)
        if chain is None:
            continue
        reached.extend(
            [*head.split("."), *chain[1:]]
            for head in {chain[0], *imported.get(chain[0], set())}
        )
    wanted = SYS_MODULES.split(".")
    for parts in reached:
        if any(parts[at : at + 2] == wanted for at in range(len(parts) - 1)):
            _refuse(module=module, used=SYS_MODULES)


def _refuse(*, module: str, used: str) -> None:
    msg = (
        f"{module} uses {used}, which the code hash cannot follow, so"
        " builds may not use it"
    )
    raise CodeHashError(msg)


def _dump(*, tree: ast.Module) -> str:
    # Docstrings of modules and functions are documentation; dropping them
    # keeps a reworded one from changing the hash, as a comment would not.
    # A class's is kept: pydantic writes it into a model's schema
    for node in ast.walk(tree):
        if isinstance(node, ast.Module | ast.FunctionDef | ast.AsyncFunctionDef):
            body = node.body
            if body and _is_docstring(node=body[0]):
                node.body = body[1:] or [ast.Pass()]
        _drop_left_out(node=node)
    # 3.15 dumps the text 3.14 does, so moving to it moves no code hash,
    # unless a string holds a character only 3.15's newer Unicode counts as
    # printable, which repr escapes on 3.14. 3.15 leaves out each ctx=Load()
    # 3.14 prints unless show_empty is set, and with it 3.14 prints each
    # empty list it would leave out, so those are dropped first
    return ast.dump(
        tree, annotate_fields=True, include_attributes=False, show_empty=True
    )


def _drop_left_out(*, node: ast.AST) -> None:
    # An empty list, which 3.14 leaves out of the dump, and a false is_lazy,
    # which 3.15 adds to each import that is not lazy. A field dropped reads
    # as missing, or as its class's None, and the dump leaves out both
    for name, value in list(ast.iter_fields(node)):
        if value == [] or (name == IS_LAZY and value == 0):
            delattr(node, name)


def _is_docstring(*, node: ast.stmt) -> bool:
    return (
        isinstance(node, ast.Expr)
        and isinstance(node.value, ast.Constant)
        and isinstance(node.value.value, str)
    )

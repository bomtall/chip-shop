import tomllib
from typing import TYPE_CHECKING, NoReturn

from pydantic import ValidationError

from fryer.core.declaration import Declaration
from fryer.core.fetch_pattern import pattern_problems
from fryer.core.link_suffixes import suffix_problems
from fryer.core.problems import listed
from fryer.core.release_names import filename_date_problems, name_problems
from fryer.core.vocabulary import vocabulary_problems
from fryer.validate.registry import RegistryError, declared_validator

if TYPE_CHECKING:
    from pathlib import Path

    from pydantic_core import ErrorDetails

    from fryer.core.declaration import Table


class DeclarationError(Exception):
    pass


def load_declaration(*, path: Path) -> Declaration:
    # Apart from fryer.core.declaration, which every build reaches, so that the
    # vocabulary of validators it checks is reached by no build
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        msg = f"{path}: not readable as UTF-8 text: {error}"
        raise DeclarationError(msg) from error
    try:
        data = tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        msg = f"{path}: not valid TOML: {error}"
        raise DeclarationError(msg) from error
    try:
        declaration = Declaration.model_validate(data)
    except ValidationError as error:
        problems = [describe_error(error=each) for each in error.errors()]
        _refuse(path=path, problems=problems)
    if declaration.table is not None:
        problems = [
            *vocabulary_problems(table=declaration.table),
            *_validator_problems(table=declaration.table),
        ]
        if problems:
            _refuse(path=path, problems=problems)
    problems = [
        *pattern_problems(declaration=declaration),
        *name_problems(keys=declaration.keys),
        *suffix_problems(keys=declaration.keys),
        *filename_date_problems(source=declaration.source),
    ]
    if problems:
        _refuse(path=path, problems=problems)
    if path.stem != declaration.name:
        msg = (
            f"{path}: a declaration file is named after its asset,"
            f" so this one must be {declaration.name}.toml"
        )
        raise DeclarationError(msg)
    return declaration


def _validator_problems(*, table: Table) -> list[str]:
    # Each declared validator built as a run builds it, so a parameter it
    # does not take, or one it needs and lacks, is found as the file loads
    problems: list[str] = []
    for place, declared in enumerate(table.validators):
        where = ("table", "validators", str(place))
        try:
            declared_validator(declared=declared)
        except RegistryError as error:
            problems.append(f"{'.'.join(where)}.name: {error}")
        except ValidationError as error:
            problems += [
                _described(within=(*where, "params"), error=each)
                for each in error.errors()
            ]
    return problems


def _refuse(*, path: Path, problems: list[str]) -> NoReturn:
    raise DeclarationError(listed(heading=str(path), problems=problems))


def describe_error(*, error: ErrorDetails) -> str:
    return _described(within=(), error=error)


def _described(*, within: tuple[str, ...], error: ErrorDetails) -> str:
    # within names where the model that refused it is, in the file
    where = ".".join([*within, *(str(part) for part in error["loc"])]) or "the file"
    return f"{where}: {error['msg'].removeprefix('Value error, ')}"

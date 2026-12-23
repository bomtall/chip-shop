import tomllib
from typing import TYPE_CHECKING, NoReturn

from pydantic import ValidationError

from fryer.core.declaration import Declaration
from fryer.core.fetch_pattern import pattern_problems
from fryer.core.vocabulary import vocabulary_problems

if TYPE_CHECKING:
    from pathlib import Path

    from pydantic_core import ErrorDetails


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
        problems = vocabulary_problems(table=declaration.table)
        if problems:
            _refuse(path=path, problems=problems)
    problems = pattern_problems(declaration=declaration)
    if problems:
        _refuse(path=path, problems=problems)
    if path.stem != declaration.name:
        msg = (
            f"{path}: a declaration file is named after its asset,"
            f" so this one must be {declaration.name}.toml"
        )
        raise DeclarationError(msg)
    return declaration


def _refuse(*, path: Path, problems: list[str]) -> NoReturn:
    listed = "\n".join(f"  {problem}" for problem in problems)
    msg = f"{path}:\n{listed}"
    raise DeclarationError(msg)


def describe_error(*, error: ErrorDetails) -> str:
    where = ".".join(str(part) for part in error["loc"]) or "the file"
    return f"{where}: {error['msg'].removeprefix('Value error, ')}"

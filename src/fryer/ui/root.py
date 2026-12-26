from pathlib import Path
from typing import Protocol

# The argument fryer ui names the access class's tree in, for every page
ROOT = "root"


class ConsoleArgumentError(Exception):
    pass


class Arguments(Protocol):
    # As marimo's cli_args gives a page the arguments after --

    def get(self, key: str, /) -> object: ...


def console_root(*, args: Arguments) -> Path:
    # marimo reads a value that looks like a number as one, so the tree's
    # path is checked to be text, not taken on trust
    root = args.get(ROOT)
    if not isinstance(root, str):
        msg = f"a console page reads the tree fryer ui names as --{ROOT}, not {root!r}"
        raise ConsoleArgumentError(msg)
    return Path(root)

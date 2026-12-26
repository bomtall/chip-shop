import tomllib
from pathlib import PurePosixPath

from pydantic import ValidationError

from fryer.core.declaration import AssetName, Key
from fryer.core.frozen import FrozenModel
from fryer.core.ids import Digest

# In the checkout, one folder per dataset, named after it, holding its example
EXAMPLES = "examples"
GOLDEN = "golden.toml"


class GoldenError(Exception):
    pass


class Golden(FrozenModel):
    # The content hash each key of an example's fixture builds to. A change to it
    # is how a change of output is declared, and what promotion reads
    content: dict[Key, Digest]


def golden_path(*, asset: AssetName) -> PurePosixPath:
    # Within the checkout, as git names it at any commit
    return PurePosixPath(EXAMPLES, asset, GOLDEN)


def parse_golden(*, text: str, where: str) -> Golden:
    # where names the file, and the commit it was read at, for the message
    try:
        return Golden.model_validate(tomllib.loads(text))
    except (tomllib.TOMLDecodeError, ValidationError) as error:
        msg = f"{where} is not a golden file: {error}"
        raise GoldenError(msg) from error

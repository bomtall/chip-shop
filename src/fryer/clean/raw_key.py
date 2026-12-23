from pathlib import Path

from fryer.core.declaration import Key, Source
from fryer.core.frozen import FrozenModel


class RawKey(FrozenModel):
    # One key's raw file, as the config-driven build reads it: the source and
    # key it was fetched for, as a zip's members depend on both, and a folder
    # for what the build copies out of it, kept until the frame is collected
    path: Path
    source: Source
    key: Key
    into: Path

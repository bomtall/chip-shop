from fryer.core.clock import UtcDatetime
from fryer.core.frozen import FrozenModel


class Probed(FrozenModel):
    # What a source says of a file without sending it, to compare with what the
    # last fetch of it recorded; each None where the source sends none
    final_url: str
    etag: str | None
    last_modified: UtcDatetime | None
    # The bytes it would send, as asked for, uncompressed
    size: int | None

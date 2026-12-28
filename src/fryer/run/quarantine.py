from functools import partial
from typing import TYPE_CHECKING

from fryer.core.declaration import RAW_PREFIX
from fryer.run.judgement import Judgement
from fryer.store.fetch_record import stored_size
from fryer.store.interface import KeyRef
from fryer.validate.raw import RawSubject
from fryer.validate.raw_attached import raw_validators

if TYPE_CHECKING:
    from fryer.core.declaration import Declaration
    from fryer.core.ids import ContentHash
    from fryer.store.interface import Store
    from fryer.store.ledger_export import FetchRow


class QuarantineError(Exception):
    pass


def judge_download(
    *,
    declaration: Declaration,
    store: Store,
    fetch: FetchRow,
    published: ContentHash | None,
) -> Judgement:
    """Judge a stored download by its source's raw validators.

    published is what readers see now under the key, None until one is. Its
    bytes are kept in the raw store whatever it finds, as nothing can fetch
    them again; the run publishes and builds from only what result() gives as
    Built, so a quarantined download reaches neither.
    """
    asset = f"{RAW_PREFIX}{declaration.name}"
    if fetch.asset != asset:
        msg = f"a fetch of {fetch.asset} is not judged as {asset}"
        raise QuarantineError(msg)
    # Judged as stored, since what is stored is what would be built from
    subject = RawSubject(
        read=partial(store.open_raw, content=fetch.content_hash),
        size=fetch.bytes,
        previous_size=(
            None if published is None else stored_size(store=store, content=published)
        ),
    )
    return Judgement(
        ref=KeyRef.of(item=fetch),
        content_hash=fetch.content_hash,
        checks=tuple(
            validator.check(subject=subject)
            for validator in raw_validators(declaration=declaration, key=fetch.key)
        ),
        waived=(),
    )

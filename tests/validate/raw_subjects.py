import io
from contextlib import nullcontext

from fryer.validate.raw import RawSubject


def raw_subject_of(*, data: bytes, previous_size: int | None) -> RawSubject:
    return RawSubject(
        read=lambda: nullcontext(io.BytesIO(data)),
        size=len(data),
        previous_size=previous_size,
    )

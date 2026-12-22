from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING, ClassVar

from fryer.core.frozen import FrozenModel
from fryer.validate.validator import ValidatorName

if TYPE_CHECKING:
    from collections.abc import Callable
    from contextlib import AbstractContextManager
    from typing import BinaryIO

    from fryer.validate.validator import Check


@dataclass(frozen=True, kw_only=True)
class RawSubject:
    # What a raw validator judges: one download, as the raw store keeps it,
    # before it is published or anything is built from it
    read: Callable[[], AbstractContextManager[BinaryIO]]
    size: int
    # Of what readers see now under the same key; None until one is published
    previous_size: int | None


class RawValidator(FrozenModel, ABC):
    # A raw file has no profile or rows yet, so it is judged apart from a built
    # key, by its bytes; its fields are its parameters, as a Validator's are
    name: ClassVar[ValidatorName]

    @abstractmethod
    def check(self, *, subject: RawSubject) -> Check: ...

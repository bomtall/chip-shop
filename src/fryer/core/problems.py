import textwrap
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable


def listed(*, heading: str, problems: Iterable[str]) -> str:
    # Each problem indented under what they are problems of, every line of a
    # problem that spans several, so a refusal reads as one block
    return "\n".join(
        [f"{heading}:", *(textwrap.indent(problem, "  ") for problem in problems)]
    )

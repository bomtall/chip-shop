from typing import TYPE_CHECKING

from fryer.core.frozen import FrozenModel
from fryer.core.sheet_layout import PARTED_BY, LayoutError, text_of

if TYPE_CHECKING:
    from fryer.core.declaration import Source

# The param of a source of publications some of whose files write a mark
# after a key's text, as NHS England's VTE risk assessment writes one trust's
# code RWW* in the first file of 2015-16's third quarter, whose note says *
# marks a provider whose data has quality issues after a change of its local
# IT system, and RWW in every other file: the key column, a colon, and the
# mark, as org_code: *. As the owners decided on 2027-01-01, a field that ends
# with the mark is read less it, so the key matches across files, and the
# mark is kept, true or false, in the column the reader adds beside it, named
# in fryer.core.publications with the others it adds, which the table
# declares under a name of its own, as a figure's revision mark is kept in
# marked_revised. One column and one mark, as one flag keeps one mark, and
# the mark one character that is no letter, digit or space, as a key's own
# last character could be any of those, and a longer mark could overlap a key
# ending with its start, so no key is read less a character of its own. Here,
# not with the sections, as a file read by its header row alone may write
# one too
KEY_MARKS = "key_marks"
MARK_AFTER = ":"
# What the param is, as a refusal says
KEY_MARKS_SAY = (
    "a key column, a colon, then the mark its fields may end with, as"
    f" org_code{MARK_AFTER} *"
)


class KeyMarks(FrozenModel):
    # The key column whose fields may end with the mark, and the mark
    column: str
    mark: str


def key_marks_of(*, source: Source) -> KeyMarks | None:
    # None where not given, so every key is read as written, as before. The
    # column and the mark each less the spaces at their ends, so the spaces
    # beside the colon are no part of either
    text = text_of(source=source, name=KEY_MARKS, says=KEY_MARKS_SAY)
    if text is None:
        return None
    column, after, mark = (part.strip() for part in text.partition(MARK_AFTER))
    if not (after and column and mark) or PARTED_BY in text:
        msg = (
            f"params.{KEY_MARKS} is {KEY_MARKS_SAY}, one column and one mark, as"
            f" the reader keeps one mark in one flag: {text}"
        )
        raise LayoutError(msg)
    if len(mark) != 1 or mark.isalnum():
        msg = (
            f"params.{KEY_MARKS} gives the mark {mark}, where a mark is one"
            " character that is no letter, digit or space, so no key is read"
            " less a character of its own"
        )
        raise LayoutError(msg)
    return KeyMarks(column=column, mark=mark)

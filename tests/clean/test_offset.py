import pytest

from fryer.clean.offset import Offset, split_offsets


@pytest.mark.parametrize(
    ("time_format", "pieces"),
    [
        ("%Y-%m-%d", ["%Y-%m-%d"]),
        ("%Y-%m-%dT%H:%M%z", ["%Y-%m-%dT%H:%M", Offset.HOURS_MINUTES]),
        ("%:z %d/%m/%Y", [Offset.HOURS_COLON_MINUTES, " %d/%m/%Y"]),
        ("%H:%M %z %z", ["%H:%M ", Offset.HOURS_MINUTES, " ", Offset.HOURS_MINUTES]),
        # A percent sign and a z, not an offset
        ("%Y %%z", ["%Y %%z"]),
        ("%Y %%%z", ["%Y %%", Offset.HOURS_MINUTES]),
        # A percent sign and a Z or +, not a zone name or ISO 8601
        ("%Y %%Z %z", ["%Y %%Z ", Offset.HOURS_MINUTES]),
        ("%Y %%+", ["%Y %%+"]),
    ],
)
def test_a_format_is_split_at_its_offsets(
    time_format: str, pieces: list[str | Offset]
) -> None:
    assert split_offsets(column="sold", time_format=time_format) == pieces

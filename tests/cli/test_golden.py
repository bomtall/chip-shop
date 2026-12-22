from typing import TYPE_CHECKING

import pytest

from fryer.run.output import OUTPUTS, Command, output_json
from tests.cli.golden import GOLDEN, golden_path, golden_texts

if TYPE_CHECKING:
    from pathlib import Path


def test_each_command_prints_its_golden_json(tmp_path: Path) -> None:
    texts = golden_texts(folder=tmp_path)

    for command, text in texts.items():
        path = golden_path(command=command)
        stale = (
            f"{path} is out of date: run uv run python -m tests.cli.regenerate"
            " and review the diff"
        )
        assert path.read_text(encoding="utf-8") == text, stale


@pytest.mark.parametrize("command", list(Command))
def test_each_golden_is_its_command_output_as_schemas_describes(
    command: Command,
) -> None:
    # The committed schemas are the models' own, which test_output checks, so
    # a golden that reads back to the same text is valid against its schema
    text = golden_path(command=command).read_text(encoding="utf-8")

    output = OUTPUTS[command].model_validate_json(text)

    assert output_json(output=output) == text


def test_the_golden_folder_holds_one_file_per_command() -> None:
    expected = {golden_path(command=command).name for command in Command}

    assert {path.name for path in GOLDEN.iterdir()} == expected

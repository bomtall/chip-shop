import tempfile
from pathlib import Path

from tests.cli.golden import golden_path, golden_texts


def main() -> None:
    # The only way the golden command output changes; review the diff it makes
    with tempfile.TemporaryDirectory() as directory:
        texts = golden_texts(folder=Path(directory))
    for command, text in texts.items():
        golden_path(command=command).write_text(text, encoding="utf-8")


if __name__ == "__main__":
    main()

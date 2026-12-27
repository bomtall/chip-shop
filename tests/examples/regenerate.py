import sys
import tempfile
from pathlib import Path

from fryer.core.golden import GOLDEN, Golden
from tests.examples.golden import EXAMPLES, built, example_keys, golden_text


def main() -> None:
    # The only way a golden hash changes; the diff it makes is the declaration
    # that a change alters the data of these assets
    for folder in sorted(EXAMPLES.iterdir()):
        asset = folder.name
        with tempfile.TemporaryDirectory() as directory:
            content = {
                key: built(asset=asset, key=key, location=Path(directory))
                for key in example_keys(asset=asset)
            }
        text = golden_text(golden=Golden(content=content))
        (folder / GOLDEN).write_text(text, encoding="utf-8")
        sys.stdout.write(f"{asset}: {len(content)} keys\n")


if __name__ == "__main__":
    main()

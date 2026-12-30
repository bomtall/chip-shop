from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pathlib import Path

    import pytest


def read_from(*, space: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # fryer.read reading the space through the settings alone, as a person's
    # notebook reads production
    monkeypatch.setenv("FRYER_ENV", "dev")
    monkeypatch.delenv("FRYER_PATH_WRITE", raising=False)
    monkeypatch.setenv("FRYER_PATH_READ", str(space.parent))

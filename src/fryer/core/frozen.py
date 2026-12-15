from pydantic import BaseModel


class FrozenModel(BaseModel, extra="forbid", frozen=True):
    """Fields are never reassigned; a misspelt field fails instead of being dropped."""

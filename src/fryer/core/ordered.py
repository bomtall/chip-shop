def refuse_unordered(*, low: float, high: float) -> None:
    # Written so that NaN, which compares as nothing, is refused too
    if not low <= high:
        msg = f"low must not be above high, but {low} is above {high}"
        raise ValueError(msg)

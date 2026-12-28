from typing import TYPE_CHECKING

from fryer.store.interface import KeyRef

if TYPE_CHECKING:
    from collections.abc import Iterable

    from fryer.store.ledger_export import CheckRow, FetchRow


def cleared(*, fetch: FetchRow, checks: Iterable[CheckRow]) -> bool:
    # Whether the run that fetched a download judged it and found nothing
    # wrong: a quarantined one is never built from
    ref = KeyRef.of(item=fetch)
    passed = [
        check.passed
        for check in checks
        if check.run == fetch.run
        and KeyRef.of(item=check) == ref
        and check.content_hash == fetch.content_hash
    ]
    return bool(passed) and all(passed)

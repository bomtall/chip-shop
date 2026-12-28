import json
from typing import TYPE_CHECKING

from tests.clean.visits import MEDIA_TYPES
from tests.fetch.local import CSV, Reply

if TYPE_CHECKING:
    from collections.abc import Sequence


def attachment(*, filename: str, url: str, size: int) -> dict[str, object]:
    # As GOV.UK's Content API describes a file a page attaches, with fields of
    # its own beside those govuk_attachment reads
    return {
        "attachment_type": "file",
        "content_type": CSV,
        "file_size": size,
        "filename": filename,
        "id": "9605847",
        "title": "Synthetic use by region, 2005 to 2025",
        "url": url,
    }


def workbook(*, filename: str, url: str, size: int) -> dict[str, object]:
    # As the Content API describes an XLSX workbook a page attaches
    return {
        **attachment(filename=filename, url=url, size=size),
        "content_type": MEDIA_TYPES["xlsx"],
    }


def json_reply(*, body: object) -> Reply:
    # As the Content API serves any answer
    headers = {"content-type": "application/json; charset=utf-8"}
    return Reply(status=200, headers=headers, body=json.dumps(body).encode())


def content_item(*, attachments: Sequence[object], updated: str) -> Reply:
    # A page's content item, listing each file it attaches, and when anything
    # on the page last changed
    item = {
        "details": {"attachments": list(attachments), "body": "<p>Synthetic</p>"},
        "public_updated_at": updated,
    }
    return json_reply(body=item)

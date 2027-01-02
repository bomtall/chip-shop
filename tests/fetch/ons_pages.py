from dataclasses import dataclass
from typing import TYPE_CHECKING

from tests.clean.visits import MEDIA_TYPES
from tests.fetch.local import Reply

if TYPE_CHECKING:
    from collections.abc import Sequence

# What the ONS serves a dataset's page and its workbooks as
HTML = "text/html; charset=UTF-8"
XLSX = MEDIA_TYPES["xlsx"]
XLS = "application/vnd.ms-excel"


@dataclass(frozen=True, kw_only=True)
class Edition:
    # An edition as a dataset's page lists it: its name in its path, and the
    # file of each format it holds
    name: str
    files: tuple[str, ...]


def file_link(*, path: str, edition: str, filename: str) -> str:
    # As the page links to a file: from the site's root, named in its uri
    return f"/file?uri={path}/{edition}/{filename}"


def dataset_page(*, path: str, editions: Sequence[Edition]) -> Reply:
    """Write a dataset's page in the ONS's form, its editions newest first.

    Each edition has a button for each file, its text the format and a size
    rounded to a tenth of a kilobyte, and a link to its own page, where its
    earlier versions are; the page links to its Welsh copy too.
    """
    listed = "".join(
        f'<div class="show-hide"><h3>{edition.name} edition of this dataset </h3>'
        + "".join(
            f'<a href="{file_link(path=path, edition=edition.name, filename=name)}"'
            ' class="btn btn--primary"><span>xlsx (59.9 KB)</span></a>'
            for name in edition.files
        )
        + f'<p><a href="{path}/{edition.name}">Previous versions </a> of this data'
        " are available.</p></div>"
        for edition in editions
    )
    html = (
        '<!DOCTYPE html><html lang="en"><head><title>Synthetic dataset</title></head>'
        f'<body><a href="https://cy.example.org{path}">Cymraeg (CY)</a>'
        f"<h2>Edition in this dataset</h2>{listed}<footer>All content is available"
        ' under the <a href="http://www.nationalarchives.gov.uk/doc/'
        'open-government-licence/version/3/">Open Government Licence v3.0</a>,'
        " except where otherwise stated</footer></body></html>"
    )
    return Reply(status=200, headers={"content-type": HTML}, body=html.encode())

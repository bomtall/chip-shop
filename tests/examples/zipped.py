import shutil
import zipfile
from typing import TYPE_CHECKING

from tests.examples.xls_folder import is_xls_folder, xls_folder

if TYPE_CHECKING:
    from pathlib import Path

# One time for every member, so a folder zips to the same bytes every time
WHEN = (2000, 1, 1, 0, 0, 0)


def zip_folder(*, folder: Path, to: Path) -> Path:
    # Each file under the folder as a member, named by its path from the folder
    with zipfile.ZipFile(to, "w") as archive:
        for path in sorted(each for each in folder.rglob("*") if each.is_file()):
            info = zipfile.ZipInfo(path.relative_to(folder).as_posix(), date_time=WHEN)
            info.compress_type = zipfile.ZIP_DEFLATED
            archive.writestr(info, path.read_bytes())
    return to


def served(*, raw: Path, into: Path) -> Path:
    # A fixture as its source serves it: a file as it is, and a folder, which
    # can be read and reviewed where a zip cannot, as a zip of what it holds,
    # or as the XLS workbook of the sheets it holds
    if raw.is_file():
        return raw
    if is_xls_folder(folder=raw):
        return xls_folder(folder=raw, to=into / f"{raw.name}.xls")
    return zip_folder(folder=raw, to=into / f"{raw.name}.zip")


def overlaid(*, variant: Path, fixture: Path, into: Path) -> Path:
    # A variant folder holds only the files it changes, so a defect is seen
    # at a glance; it is judged as its key's fixture with them laid over it
    folder = into / variant.name
    shutil.copytree(fixture, folder)
    shutil.copytree(variant, folder, dirs_exist_ok=True)
    return folder

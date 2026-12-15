from fryer.run.output import Command
from tests.run.sample_output import FileKind, expected_text, file_path


def main() -> None:
    # The only way the files in schemas/ change; review the diff it makes
    for command in Command:
        for kind in FileKind:
            path = file_path(command=command, kind=kind)
            path.write_text(expected_text(command=command, kind=kind), encoding="utf-8")


if __name__ == "__main__":
    main()

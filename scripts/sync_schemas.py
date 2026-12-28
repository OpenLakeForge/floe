"""Copy the definitions of `schemas/project.schema.yaml` into the other editor schemas that have them.

An editor loads one file, so each schema holds its own copy. Edit a shared definition in `project.schema.yaml`, then
run this script. With `--check` it writes nothing and fails when a copy differs.
"""

import re
import sys
from pathlib import Path

SCHEMAS = Path(__file__).parents[1] / "schemas"
START = re.compile(r"^(\$defs:.*\n)", re.MULTILINE)  # the last key of every schema
DEFINITION = re.compile(r"^  (\w+):.*\n(?:(?!  \w).*\n)+", re.MULTILINE)  # up to the next one, comments included


def split(path: Path) -> list[str]:
    """The text before the definitions, their key, and the definitions."""
    return START.split(path.read_text().rstrip("\n") + "\n", maxsplit=1)


def synced(path: Path, originals: dict[str, str]) -> str:
    head, start, definitions = split(path)
    definitions = DEFINITION.sub(lambda match: originals.get(match[1], match[0]), definitions)
    # a definition that the file refers to and does not have yet
    while missing := set(re.findall(r"#/\$defs/(\w+)", head + definitions)) - {
        match[1] for match in DEFINITION.finditer(definitions)
    }:
        definitions += "".join(originals[name] for name in sorted(missing))
    return head + start + definitions


def main() -> int:
    project = SCHEMAS / "project.schema.yaml"
    originals = {match[1]: match[0] for match in DEFINITION.finditer(split(project)[2])}
    stale = [
        (path, text)
        for path in sorted(SCHEMAS.glob("*.schema.yaml"))
        if (text := synced(path, originals)) != path.read_text()
    ]
    for path, text in stale:
        if "--check" in sys.argv:
            print(f"{path.name} differs from project.schema.yaml: run scripts/sync_schemas.py")
        else:
            path.write_text(text)
            print(f"updated {path.name}")
    return int("--check" in sys.argv and bool(stale))


if __name__ == "__main__":
    sys.exit(main())

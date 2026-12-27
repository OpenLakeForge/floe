"""Copy the definitions of `schemas/project.schema.yaml` into the other editor schemas that have them.

An editor loads one file, so each schema holds its own copy. Edit a shared definition in `project.schema.yaml`, then
run this script. With `--check` it writes nothing and fails when a copy differs.
"""

import re
import sys
from pathlib import Path

SCHEMAS = Path(__file__).parents[1] / "schemas"
START = "\n$defs:\n"  # the last key of every schema
DEFINITION = re.compile(r"^  (\w+):\n(?:\n* {4}.*\n)+", re.MULTILINE)


def synced(text: str, originals: dict[str, str]) -> str:
    head, start, definitions = text.partition(START)
    definitions = DEFINITION.sub(lambda match: originals.get(match[1], match[0]), definitions)
    # a definition that a copy refers to and the file does not have yet
    while missing := set(re.findall(r"#/\$defs/(\w+)", definitions)) - {m[1] for m in DEFINITION.finditer(definitions)}:
        definitions += "".join(originals[name] for name in sorted(missing))
    return head + start + definitions


def main() -> int:
    project = SCHEMAS / "project.schema.yaml"
    originals = {match[1]: match[0] for match in DEFINITION.finditer(project.read_text().partition(START)[2])}
    stale = [
        (path, text)
        for path in sorted(SCHEMAS.glob("*.schema.yaml"))
        if (text := synced(path.read_text(), originals)) != path.read_text()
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

"""The complete configs shown in `docs/` and the README are configs Floe accepts."""

import re
import shutil
from collections.abc import Iterator
from pathlib import Path
from textwrap import dedent

import pytest

import floe

ROOT = Path(__file__).parents[2]
# Blocks that are no config, with the reason.
NOT_A_CONFIG = {
    "docs/reference/config.md: Structure at a glance": "an outline: `{ ... }` stands for the parts it leaves out",
}
HEADING_OR_BLOCK = re.compile(
    r"^#+ (?P<heading>[^\n]+)|^ *```(?P<language>\w*)[^\n]*\n(?P<text>.*?)^ *```", re.MULTILINE | re.DOTALL
)


def configs() -> Iterator[object]:
    """Each YAML block with a `version` key at its top level, by file and heading; one without it is a fragment."""
    for path in (ROOT / "README.md", *sorted((ROOT / "docs").rglob("*.md"))):
        heading = ""
        for match in HEADING_OR_BLOCK.finditer(path.read_text()):
            heading = match["heading"] or heading
            text = dedent(match["text"] or "")
            if match["language"] in ("yaml", "yml") and re.search("^version:", text, re.MULTILINE):
                where = f"{path.relative_to(ROOT)}: {heading}"
                skip = [pytest.mark.skip(reason=NOT_A_CONFIG[where])] if where in NOT_A_CONFIG else []
                yield pytest.param(text, id=where, marks=skip)


@pytest.mark.parametrize("text", configs())
def test_a_config_in_the_docs_is_valid(tmp_path: Path, text: str) -> None:
    shutil.copytree(ROOT / "example/project", tmp_path, dirs_exist_ok=True)  # the files a config includes
    config = tmp_path / "config.yml"
    config.write_text(text)
    from_profile = dict.fromkeys(re.findall(r"\{\{([A-Z_]+)\}\}", text), "value")
    floe.validate(str(config), profile_vars=from_profile)

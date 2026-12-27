import ast
from collections.abc import Iterator
from graphlib import TopologicalSorter
from importlib.metadata import version
from pathlib import Path

import floe

SRC = Path(floe.__file__).parent


def test_version_matches_metadata() -> None:
    assert floe.__version__ == version("floe-python")


def _module(path: Path) -> str:
    return ".".join(("floe", *path.relative_to(SRC).with_suffix("").parts)).removesuffix(".__init__")


def _import_time(body: list[ast.stmt]) -> Iterator[ast.Import | ast.ImportFrom]:
    """The imports that run when the module is imported: not those inside functions."""
    for node in body:
        if isinstance(node, ast.Import | ast.ImportFrom):
            yield node
        elif not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            for field in ("body", "orelse", "finalbody", "handlers"):
                yield from _import_time(getattr(node, field, []))


def test_no_module_level_import_cycle() -> None:
    """A cycle works only while its imports run in one lucky order. `graphlib.CycleError` names the modules."""
    paths = {_module(p): p for p in SRC.rglob("*.py")}
    graph: dict[str, set[str]] = {}
    for module, path in paths.items():
        found = graph[module] = set[str]()
        for node in _import_time(ast.parse(path.read_text(encoding="utf-8")).body):
            if isinstance(node, ast.Import):
                found |= {a.name for a in node.names if a.name in paths}
            elif node.module in paths:
                names = {f"{node.module}.{a.name}" for a in node.names}
                found |= names & paths.keys()
                if names - paths.keys():  # a name the module itself defines
                    found.add(node.module)
    TopologicalSorter(graph).prepare()

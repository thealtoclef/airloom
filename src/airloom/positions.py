"""Turn the key paths of an AirloomError into `file:line:column`, reading the file's YAML node tree."""

from __future__ import annotations

from pathlib import Path

import yaml

from airloom.errors import AirloomError, Key


def locate(*, path: Path, key: Key) -> tuple[int, int]:
    """Position of the value at `key`; a missing key is reported at the mapping that should contain it."""
    node = yaml.compose(path.read_text(encoding="utf-8"))
    for part in key:
        child = None
        if isinstance(node, yaml.MappingNode):
            child = next((value for name, value in node.value if name.value == part), None)
        elif isinstance(node, yaml.SequenceNode) and isinstance(part, int) and part < len(node.value):
            child = node.value[part]
        if child is None:
            break
        node = child
    if node is None:
        return 1, 1
    return node.start_mark.line + 1, node.start_mark.column + 1


def render_error(error: AirloomError) -> str:
    lines = []
    for problem in error.problems:
        if problem.key is None:
            lines.append(f"{error.path}: {problem.message}")
        else:
            line, column = locate(path=Path(error.path), key=problem.key)
            lines.append(f"{error.path}:{line}:{column}: {problem.message}")
    return "\n".join(lines)

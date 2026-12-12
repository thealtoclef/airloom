"""Load and resolve a project's files. Reads only files inside the bundle root."""

from __future__ import annotations

import importlib
import re
from collections.abc import Hashable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from pydantic import ValidationError
from yaml.constructor import ConstructorError

from airloom.errors import AirloomError, Key
from airloom.spec import DefaultsSet, ProjectFile

ENV_REF = re.compile(r"\$\{env\.([A-Za-z_][A-Za-z0-9_.]*)\}")


class UniqueKeyLoader(yaml.SafeLoader):
    """PyYAML's safe loader, except that a key repeated in one mapping is an error rather than the last one winning."""

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[Any, Any]:
        seen: set[Any] = set()
        for key_node, _ in node.value:
            # a merge key (`<<`) may repeat, and a key written out may override a merged one
            if key_node.tag == "tag:yaml.org,2002:merge":
                continue
            key = self.construct_object(key_node, deep=deep)
            # an unhashable key is left to the safe loader, which rejects it
            if isinstance(key, Hashable) and key in seen:
                raise ConstructorError(None, None, f"Duplicate key {key!r}", key_node.start_mark)
            seen.add(key)
        return super().construct_mapping(node, deep=deep)


def read_yaml(path: Path) -> Any:
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise AirloomError(path=path, message=f"Cannot read file: {exc.strerror}") from exc
    try:
        return yaml.load(text, Loader=UniqueKeyLoader)
    except yaml.YAMLError as exc:
        raise AirloomError(path=path, message=f"Invalid YAML: {exc}") from exc


def resolve_inside(*, root: Path, relpath: str, referenced_from: Path, key: Key | None = None) -> Path:
    target = (root / relpath).resolve()
    if not target.is_relative_to(root.resolve()):
        raise AirloomError(path=referenced_from, message=f"{relpath!r} resolves outside the bundle", key=key)
    return target


def import_attribute(import_path: str) -> Any:
    module_name, _, attribute = import_path.partition(":")
    obj: Any = importlib.import_module(module_name)
    for part in attribute.split("."):
        obj = getattr(obj, part)
    return obj


@dataclass(frozen=True)
class Project:
    """A project file bound to one of its environments. Everything here comes from files in the bundle."""

    root: Path
    path: Path
    environment: str
    file: ProjectFile

    @classmethod
    def load(cls, *, root: Path, project_file: str, environment: str) -> Project:
        path = resolve_inside(root=root, relpath=project_file, referenced_from=root)
        try:
            parsed = ProjectFile.model_validate(read_yaml(path))
        except ValidationError as exc:
            raise AirloomError.from_validation_error(path=path, error=exc) from exc
        if environment not in parsed.environments:
            raise AirloomError(
                path=path,
                message=f"Environment {environment!r} is not declared; declared: {sorted(parsed.environments)}",
                key=("environments",),
            )
        return cls(root=root, path=path, environment=environment, file=parsed)

    def load_defaults(self, name: str, *, referenced_from: Path) -> DefaultsSet:
        if name not in self.file.defaults:
            raise AirloomError(
                path=referenced_from,
                message=f"Defaults set {name!r} is not declared in the project file; declared: {sorted(self.file.defaults)}",
                key=("defaults",),
            )
        return self.file.defaults[name]

    def resolve_env(self, value: Any, *, referenced_from: Path, key: Key = ()) -> Any:
        """Replace `${env.key}` references with the values of the project's environment."""
        if isinstance(value, dict):
            return {k: self.resolve_env(v, referenced_from=referenced_from, key=(*key, k)) for k, v in value.items()}
        if isinstance(value, list):
            return [self.resolve_env(v, referenced_from=referenced_from, key=(*key, i)) for i, v in enumerate(value)]
        if not isinstance(value, str):
            return value
        if whole := ENV_REF.fullmatch(value):
            return self.lookup_env(whole.group(1), referenced_from=referenced_from, key=key)

        def substitute(match: re.Match[str]) -> str:
            resolved = self.lookup_env(match.group(1), referenced_from=referenced_from, key=key)
            if isinstance(resolved, (dict, list)):
                raise AirloomError(
                    path=referenced_from,
                    message=f"${{env.{match.group(1)}}} is not a scalar and cannot be embedded in a string",
                    key=key,
                )
            return str(resolved)

        return ENV_REF.sub(substitute, value)

    def lookup_env(self, name: str, *, referenced_from: Path, key: Key) -> Any:
        node: Any = self.file.environments[self.environment]
        for part in name.split("."):
            if not isinstance(node, dict) or part not in node:
                raise AirloomError(
                    path=referenced_from,
                    message=f"${{env.{name}}} is not defined in environment {self.environment!r}",
                    key=key,
                )
            node = node[part]
        return node

    def resolve_source(self, name: str, *, referenced_from: Path) -> str:
        if name not in self.file.sources:
            raise AirloomError(
                path=referenced_from, message=f"Source {name!r} is not declared in the project file", key=("source",)
            )
        return self.file.sources[name]

    def resolve_callable(self, name: str, *, referenced_from: Path, key: Key) -> Any:
        if name not in self.file.callables:
            raise AirloomError(
                path=referenced_from, message=f"Callable {name!r} is not declared in the project file", key=key
            )
        import_path = self.file.callables[name]
        try:
            return import_attribute(import_path)
        except (ImportError, AttributeError) as exc:
            raise AirloomError(
                path=referenced_from, message=f"Cannot import callable {name!r} ({import_path}): {exc}", key=key
            ) from exc

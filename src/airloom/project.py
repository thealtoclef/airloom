"""Load and resolve a project's files. Reads only files inside the bundle root."""

from __future__ import annotations

import importlib
import re
from collections.abc import Hashable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from pydantic import ValidationError
from yaml.constructor import ConstructorError

from airloom.assets import Location, locate_destination
from airloom.errors import AirloomError, Key
from airloom.spec import IMPORT_PATH_PATTERN, ConnectionSpec, DefaultsSet, DestinationSpec, ProjectFile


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


def check_connection(connection: ConnectionSpec) -> tuple[str, Key] | None:
    """What a connection sets that its kind of type does not take, and where; None when it is consistent."""
    if connection.is_source:
        if not re.fullmatch(IMPORT_PATH_PATTERN, connection.type):
            return f"Source type {connection.type!r} is not an import path (module:attribute)", ("type",)
        if connection.staging is not None:
            return "A dlt source has no staging; staging is a destination's", ("staging",)
    return None


@dataclass(frozen=True)
class Project:
    """
    A project file and where each of its destination connections keeps its tables. Everything here comes from
    bundle files.
    """

    root: Path
    path: Path
    file: ProjectFile
    locations: dict[str, Location | None]

    @classmethod
    def load(cls, *, root: Path, project_file: str) -> Project:
        path = resolve_inside(root=root, relpath=project_file, referenced_from=root)
        try:
            parsed = ProjectFile.model_validate(read_yaml(path))
        except ValidationError as exc:
            raise AirloomError.from_validation_error(path=path, error=exc) from exc
        locations: dict[str, Location | None] = {}
        for name, connection in parsed.connections.items():
            if problem := check_connection(connection):
                message, key = problem
                raise AirloomError(path=path, message=message, key=("connections", name, *key))
            if connection.is_source:
                continue
            try:
                locations[name] = locate_destination(connection.model_dump(include={"type", "config"}))
            except ValueError as exc:
                raise AirloomError(path=path, message=str(exc), key=("connections", name)) from exc
        return cls(root=root, path=path, file=parsed, locations=locations)

    def with_spec_connections(self, *, path: Path, connections: Mapping[str, ConnectionSpec]) -> Project:
        """A project view with connections declared by one spec; a shared name is not shadowed."""
        if not connections:
            return self
        if both := sorted(set(connections) & set(self.file.connections)):
            name = both[0]
            raise AirloomError(
                path=path,
                message=f"Connection {name!r} is declared in both the spec and the project file",
                key=("connections", name),
            )
        locations = dict(self.locations)
        for name, connection in connections.items():
            if problem := check_connection(connection):
                message, key = problem
                raise AirloomError(path=path, message=message, key=("connections", name, *key))
            if connection.is_source:
                continue
            try:
                locations[name] = locate_destination(connection.model_dump(include={"type", "config"}))
            except ValueError as exc:
                raise AirloomError(path=path, message=str(exc), key=("connections", name)) from exc
        merged = {**self.file.connections, **connections}
        return Project(
            root=self.root,
            path=self.path,
            file=self.file.model_copy(update={"connections": merged}),
            locations=locations,
        )

    def load_defaults(self, name: str, *, referenced_from: Path) -> DefaultsSet:
        if name not in self.file.defaults:
            raise AirloomError(
                path=referenced_from,
                message=f"Defaults set {name!r} is not declared in the project file; declared: {sorted(self.file.defaults)}",
                key=("defaults",),
            )
        return self.file.defaults[name]

    def resolve_connection(self, name: str, *, referenced_from: Path, key: Key) -> ConnectionSpec:
        if name not in self.file.connections:
            raise AirloomError(
                path=referenced_from,
                message=f"Connection {name!r} is not declared in the project file; declared: {sorted(self.file.connections)}",
                key=key,
            )
        return self.file.connections[name]

    def resolve_destination(
        self, name: str, *, referenced_from: Path, key: Key
    ) -> tuple[DestinationSpec, Location | None]:
        """A destination connection, and where it keeps its tables (None for a sink)."""
        connection = self.resolve_connection(name, referenced_from=referenced_from, key=key)
        if connection.is_source:
            raise AirloomError(
                path=referenced_from,
                message=f"Connection {name!r} is a dlt source ({connection.type}), not a destination",
                key=key,
            )
        destination = DestinationSpec(type=connection.type, config=connection.config, staging=connection.staging)
        return destination, self.locations[name]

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

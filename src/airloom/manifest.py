"""Read the relations a dbt project builds from its pinned `manifest.json`, and find a model among them."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

from airloom.errors import AirloomError, Key

# the node types dbt materializes as a relation on its data platform
RELATION_TYPES = frozenset({"model", "seed", "snapshot"})


@dataclass(frozen=True)
class DbtRelation:
    unique_id: str
    resource_type: str
    name: str
    database: str | None
    schema: str
    alias: str
    materialized: str

    @property
    def is_ephemeral(self) -> bool:
        return self.materialized == "ephemeral"


def load_relations(*, manifest_path: Path, referenced_from: Path, key: Key) -> dict[str, DbtRelation]:
    """Every model, seed and snapshot in the manifest, by unique id."""
    try:
        nodes = json.loads(manifest_path.read_text(encoding="utf-8"))["nodes"]
        return {
            unique_id: DbtRelation(
                unique_id=unique_id,
                resource_type=node["resource_type"],
                name=node["name"],
                database=node["database"],
                schema=node["schema"],
                alias=node["alias"],
                materialized=node["config"]["materialized"],
            )
            for unique_id, node in nodes.items()
            if node["resource_type"] in RELATION_TYPES
        }
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise AirloomError(
            path=referenced_from, message=f"Cannot read the dbt manifest {manifest_path.name}: {exc!r}", key=key
        ) from exc


def find_model(*, relations: dict[str, DbtRelation], name: str, path: Path, key: Key) -> DbtRelation:
    """The one relation named `name`; none, several or an ephemeral one is an error at `key`."""
    matches = [relation for relation in relations.values() if relation.name == name]
    if not matches:
        raise AirloomError(path=path, message=f"Model {name!r} is not in the manifest", key=key)
    if len(matches) > 1:
        unique_ids = sorted(relation.unique_id for relation in matches)
        raise AirloomError(path=path, message=f"Model {name!r} is ambiguous in the manifest: {unique_ids}", key=key)
    [relation] = matches
    if relation.is_ephemeral:
        raise AirloomError(path=path, message=f"Model {name!r} is ephemeral and builds no relation to read", key=key)
    return relation

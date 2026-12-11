"""Read the relations a dbt project builds from its pinned `manifest.json`."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

from airloom.errors import AirloomError, Key

# the node types dbt materializes as a relation in the warehouse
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
    # the fully qualified name with the adapter's quoting; None for ephemeral models
    relation_name: str | None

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
                relation_name=node["relation_name"],
            )
            for unique_id, node in nodes.items()
            if node["resource_type"] in RELATION_TYPES
        }
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise AirloomError(
            path=referenced_from, message=f"Cannot read the dbt manifest {manifest_path.name}: {exc!r}", key=key
        ) from exc


def derive_relation_asset_uri(*, template: str, relation: DbtRelation, referenced_from: Path, key: Key) -> str:
    if relation.database is None and "{database}" in template:
        raise AirloomError(
            path=referenced_from,
            message=f"Relation {relation.unique_id!r} has no database in the manifest, which {template!r} needs",
            key=key,
        )
    return template.format(database=relation.database, dataset=relation.schema, table=relation.alias)

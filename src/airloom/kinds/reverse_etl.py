"""`kind: reverse_etl`: one DltResourceOperator task per dbt model, read through the warehouse's dlt destination."""

from __future__ import annotations

import re
from pathlib import Path

from airflow.sdk import DAG, Asset

from airloom.errors import AirloomError
from airloom.kinds.common import find_bundle_file
from airloom.kinds.load import LoadTask, build_load_dag, derive_pipeline_name
from airloom.manifest import DbtRelation, derive_relation_asset_uri, load_relations
from airloom.project import Project
from airloom.spec import ReverseEtlSpec

RELATION_SOURCE = "airloom.sources.relation:relation_source"
# dlt reads a dotted cursor path as a column of another table, which a relation read alone does not have
COLUMN_NAME = re.compile(r"[A-Za-z_][\w$]*")


def find_model(*, relations: dict[str, DbtRelation], name: str, path: Path) -> DbtRelation:
    key = ("models", name)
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


def build_reverse_etl_dag(*, spec: ReverseEtlSpec, project: Project, path: Path) -> DAG:
    manifest_path = find_bundle_file(
        project=project, relpath=spec.manifest, field="manifest", label="Manifest", path=path
    )
    relations = load_relations(manifest_path=manifest_path, referenced_from=path, key=("manifest",))
    warehouse = {"type": spec.warehouse.type, "config": spec.warehouse.config}
    tasks = []
    for name, model_spec in spec.models.items():
        relation = find_model(relations=relations, name=name, path=path)
        incremental = model_spec.hints.incremental if model_spec.hints is not None else None
        if incremental is not None and not COLUMN_NAME.fullmatch(incremental.cursor_path):
            raise AirloomError(
                path=path,
                message=f"Cursor path {incremental.cursor_path!r} must be a column name to read a relation",
                key=("models", name, "hints", "incremental", "cursor_path"),
            )
        tasks.append(
            LoadTask(
                task_id=name,
                table=relation.alias,
                pipeline_name=derive_pipeline_name(source_name="reverse_etl", table=name),
                source=RELATION_SOURCE,
                source_kwargs={
                    "warehouse": warehouse,
                    "database": relation.database,
                    "schema": relation.schema,
                    "table": relation.alias,
                    "columns": model_spec.columns,
                    "chunk_size": spec.chunk_size,
                },
                table_spec=model_spec,
                inlets=[
                    Asset(
                        derive_relation_asset_uri(
                            template=spec.warehouse.asset_uri,
                            relation=relation,
                            referenced_from=path,
                            key=("warehouse", "asset_uri"),
                        )
                    )
                ],
            )
        )
    dag, _ = build_load_dag(spec=spec, kind="reverse_etl", tasks=tasks, project=project, path=path)
    return dag

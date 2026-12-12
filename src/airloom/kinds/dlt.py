"""
`kind: dlt`: one DltResourceOperator task per table, read from a dlt source or out of a connection that
holds relations, and a `refresh` param.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from airflow.sdk import DAG, Asset, Param
from pydantic import BaseModel, ValidationError

from airloom.errors import AirloomError
from airloom.kinds.common import (
    create_dag,
    find_bundle_file,
    load_spec_defaults,
    merge_disjoint,
    resolve_relation_destination,
)
from airloom.manifest import find_model, load_relations
from airloom.operators import DltResourceOperator
from airloom.operators.dlt import REFRESH_MODES
from airloom.project import Project, import_attribute
from airloom.spec import ConnectionSpec, DltSpec, RelationsArgs, TableSpec

RELATION_SOURCE = "airloom.sources.relation:relation_source"
# dlt reads a dotted cursor path as a column of another table, which a relation read alone does not have
COLUMN_NAME = re.compile(r"[A-Za-z_][\w$]*")


@dataclass(frozen=True)
class LoadTask:
    """One table to load: its task, its pipeline, and the source call that yields it."""

    task_id: str
    table: str
    pipeline_name: str
    source: str
    source_kwargs: Mapping[str, Any]
    table_spec: TableSpec
    source_secrets: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    inlets: Sequence[Asset] = ()


def derive_pipeline_name(*, source_name: str, table: str) -> str:
    return f"{source_name}__{table}"


def dump_settings(settings: BaseModel | None) -> dict[str, Any] | None:
    return None if settings is None else settings.model_dump(exclude_none=True)


def merge_connection_values(
    *,
    connection_name: str,
    field: str,
    connection_values: Mapping[str, Any],
    spec_values: Mapping[str, Any],
    path: Path,
) -> dict[str, Any]:
    """A source connection's values with the spec's for the same arguments; an argument set in both is an error."""
    if both := sorted(set(connection_values) & set(spec_values)):
        raise AirloomError(
            path=path,
            message=f"{field} keys {both} are set in both the spec and connection {connection_name!r}",
            key=(field, both[0]),
        )
    return {**connection_values, **spec_values}


def derive_source_tasks(*, spec: DltSpec, connection: ConnectionSpec, project: Project, path: Path) -> list[LoadTask]:
    """A task per table of a dlt source, whose resource of that name yields the table."""
    for name, table_spec in spec.tables.items():
        if table_spec.columns is not None:
            raise AirloomError(
                path=path,
                message="Columns are read from a connection's relations only; a dlt source's resource yields its own",
                key=("tables", name, "columns"),
            )
    try:
        import_attribute(connection.type)
    except (ImportError, AttributeError) as exc:
        raise AirloomError(
            path=path, message=f"Cannot import source {connection.type!r}: {exc}", key=("source",)
        ) from exc
    source_kwargs = merge_connection_values(
        connection_name=spec.source,
        field="source_kwargs",
        connection_values=connection.config,
        spec_values=spec.source_kwargs,
        path=path,
    )
    source_secrets = merge_connection_values(
        connection_name=spec.source,
        field="source_secrets",
        connection_values={name: ref.model_dump() for name, ref in connection.secrets.items()},
        spec_values={name: ref.model_dump() for name, ref in spec.source_secrets.items()},
        path=path,
    )
    if both := sorted(set(source_kwargs) & set(source_secrets)):
        raise AirloomError(
            path=path, message=f"Source arguments {both} are both values and secrets of the source", key=("source",)
        )
    return [
        LoadTask(
            task_id=table,
            table=table,
            pipeline_name=derive_pipeline_name(source_name=spec.source, table=table),
            source=connection.type,
            source_kwargs=source_kwargs,
            source_secrets=source_secrets,
            table_spec=table_spec,
        )
        for table, table_spec in spec.tables.items()
    ]


def find_relations(
    *, spec: DltSpec, args: RelationsArgs, project: Project, path: Path
) -> dict[str, tuple[str | None, str, str]]:
    """Each table's relation in the connection: its database (None for its own catalog), schema and name."""
    if args.manifest is not None and args.dataset is None:
        manifest_path = find_bundle_file(
            project=project, relpath=args.manifest, key=("source_kwargs", "manifest"), label="Manifest", path=path
        )
        models = load_relations(manifest_path=manifest_path, referenced_from=path, key=("source_kwargs", "manifest"))
        relations = {}
        for name in spec.tables:
            relation = find_model(relations=models, name=name, path=path, key=("tables", name))
            relations[name] = (relation.database, relation.schema, relation.alias)
        return relations
    if args.dataset is not None and args.manifest is None:
        # a dataset's table is in the connection's own catalog, under the name the spec gives it
        return {name: (None, args.dataset, name) for name in spec.tables}
    raise AirloomError(
        path=path,
        message="A connection read for its relations names them by a manifest or a dataset, one of the two",
        key=("source_kwargs",),
    )


def derive_relation_tasks(*, spec: DltSpec, project: Project, path: Path) -> list[LoadTask]:
    """
    A task per relation read out of a destination connection: a dbt model from the manifest, or a table of the
    dataset; its inlet is the relation's asset.
    """
    if spec.source_secrets:
        raise AirloomError(
            path=path,
            message=f"Connection {spec.source!r} is read with its own credentials and takes no source_secrets",
            key=("source_secrets",),
        )
    try:
        args = RelationsArgs.model_validate(spec.source_kwargs)
    except ValidationError as exc:
        raise AirloomError.from_validation_error(path=path, error=exc, prefix=("source_kwargs",)) from exc
    destination, location = resolve_relation_destination(project=project, name=spec.source, path=path, key=("source",))
    reference = {"name": spec.source, "type": destination.type, "config": destination.config}
    relations = find_relations(spec=spec, args=args, project=project, path=path)
    tasks = []
    for name, table_spec in spec.tables.items():
        incremental = table_spec.hints.incremental if table_spec.hints is not None else None
        if incremental is not None and not COLUMN_NAME.fullmatch(incremental.cursor_path):
            raise AirloomError(
                path=path,
                message=f"Cursor path {incremental.cursor_path!r} must be a column name to read a relation",
                key=("tables", name, "hints", "incremental", "cursor_path"),
            )
        database, schema, table = relations[name]
        tasks.append(
            LoadTask(
                task_id=name,
                table=table,
                pipeline_name=derive_pipeline_name(source_name=spec.source, table=name),
                source=RELATION_SOURCE,
                source_kwargs={
                    "destination": reference,
                    "database": database,
                    "schema": schema,
                    "table": table,
                    "columns": table_spec.columns,
                    "chunk_size": args.chunk_size,
                },
                table_spec=table_spec,
                inlets=[Asset(location.relation_uri(database=database, schema=schema, table=table))],
            )
        )
    return tasks


def build_dlt_dag(*, spec: DltSpec, project: Project, path: Path) -> DAG:
    if spec.bootstrap is not None and spec.bootstrap not in spec.tables:
        raise AirloomError(
            path=path, message=f"Bootstrap table {spec.bootstrap!r} is not declared in tables", key=("bootstrap",)
        )
    connection = project.resolve_connection(spec.source, referenced_from=path, key=("source",))
    if connection.is_source:
        tasks = derive_source_tasks(spec=spec, connection=connection, project=project, path=path)
    else:
        tasks = derive_relation_tasks(spec=spec, project=project, path=path)
    defaults = load_spec_defaults(spec=spec, kind="dlt", uses=frozenset({"dlt_config"}), project=project, path=path)
    dlt_config = merge_disjoint(
        spec=spec, field="dlt_config", spec_values=spec.dlt_config, defaults_values=defaults.dlt_config, path=path
    )
    own_params = {
        "refresh": Param(
            None,
            type=["null", "string"],
            enum=[None, *REFRESH_MODES],
            description="Reset the pipelines before this run: dlt's refresh mode, passed to pipeline.run",
        )
    }
    destination, _ = project.resolve_destination(spec.destination, referenced_from=path, key=("destination",))
    # the operator's one templated argument is refresh, which must reach dlt as None, not "None"
    with create_dag(spec=spec, own_params=own_params, render_native=True, project=project, path=path) as dag:
        operators = {
            task.task_id: DltResourceOperator(
                task_id=task.task_id,
                source=task.source,
                source_kwargs=task.source_kwargs,
                table=task.table,
                pipeline_name=task.pipeline_name,
                source_secrets=task.source_secrets,
                destination={"name": spec.destination, **destination.model_dump()},
                dataset_name=spec.dataset,
                hints=dump_settings(task.table_spec.hints),
                adapters=task.table_spec.adapters,
                source_settings=dump_settings(spec.source_settings),
                dlt_config=dlt_config,
                refresh="{{ params.refresh }}",
                inlets=list(task.inlets),
            )
            for task in tasks
        }
    if spec.bootstrap is not None:
        first = operators[spec.bootstrap]
        for table, operator in operators.items():
            if table != spec.bootstrap:
                first >> operator
    return dag

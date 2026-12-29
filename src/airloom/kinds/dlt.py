"""
`kind: dlt`: a dlt source's resources, or a connection's relations read out of it, split into groups of linked
resources when the DAG runs and loaded by a task each, and a `refresh` param.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from airflow.sdk import DAG, Asset, Param, TriggerRule, task_group
from pydantic import BaseModel, ValidationError

from airloom.errors import AirloomError, Key
from airloom.kinds.common import (
    create_dag,
    find_bundle_file,
    load_spec_defaults,
    resolve_relation_destination,
)
from airloom.manifest import find_model, load_relations
from airloom.operators import DltDecomposeOperator, DltSourceOperator
from airloom.operators.dlt import (
    LOOP_TASK_GROUP,
    REFRESH_MODES,
    check_load_arguments,
    derive_outlets,
    is_snapshot_complete,
)
from airloom.project import Project, import_attribute
from airloom.spec import ConnectionSpec, DefaultsSet, DltResourceSpec, DltSpec, RelationsArgs

RELATION_SOURCE = "airloom.sources.relation:relation_source"
# dlt reads a dotted cursor path as a column of another table, which a relation read alone does not have
COLUMN_NAME = re.compile(r"[A-Za-z_][\w$]*")


# a mapped task's label in the UI: the pipeline of the group it loads
GROUP_LABEL = "{{ task.pipeline_name }}"


@dataclass(frozen=True)
class SourceCall:
    """The source a spec loads, called with its arguments when the DAG runs, and the relations it reads."""

    source: str
    source_kwargs: Mapping[str, Any]
    # the dlt config section the source reads its config and secrets under; None for its own
    source_section: str | None = None
    inlets: Sequence[Asset] = ()


def dump_settings(settings: BaseModel | None) -> dict[str, Any] | None:
    return None if settings is None else settings.model_dump(exclude_none=True)


def dump_resource(resource: DltResourceSpec) -> dict[str, Any]:
    """A resource as the operators take it; its columns are the relation read's."""
    return resource.model_dump(exclude_defaults=True, exclude={"columns"})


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


def derive_source_call(*, spec: DltSpec, connection: ConnectionSpec, path: Path, connection_key: Key) -> SourceCall:
    """A dlt source, called with the connection's config and the spec's arguments in the connection's section."""
    for name, resource in (spec.resources or {}).items():
        if resource.columns is not None:
            raise AirloomError(
                path=path,
                message="Columns are read from a connection's relations only; a dlt source's resource yields its own",
                key=("resources", name, "columns"),
            )
    from dlt.extract.reference import SourceFactory

    try:
        factory = import_attribute(connection.type)
    except (ImportError, AttributeError) as exc:
        raise AirloomError(
            path=path, message=f"Cannot import source {connection.type!r}: {exc}", key=connection_key
        ) from exc
    if not isinstance(factory, SourceFactory):
        # only a dlt source factory takes the config section its secrets are read under
        raise AirloomError(path=path, message=f"Source {connection.type!r} is not a @dlt.source", key=connection_key)
    source_kwargs = merge_connection_values(
        connection_name=spec.source,
        field="source_kwargs",
        connection_values=connection.config,
        spec_values=spec.source_kwargs,
        path=path,
    )
    return SourceCall(source=connection.type, source_kwargs=source_kwargs, source_section=spec.source)


def find_relations(
    *, spec: DltSpec, args: RelationsArgs, project: Project, path: Path
) -> dict[str, tuple[str | None, str, str]]:
    """Each resource's relation in the connection: its database (None for its own catalog), schema and name."""
    resources = spec.resources
    if resources is None:
        raise AirloomError(
            path=path,
            message="A connection read for its relations needs at least one resource",
            key=("resources",),
        )
    if args.manifest is not None and args.dataset is None:
        manifest_path = find_bundle_file(
            project=project, relpath=args.manifest, key=("source_kwargs", "manifest"), label="Manifest", path=path
        )
        models = load_relations(manifest_path=manifest_path, referenced_from=path, key=("source_kwargs", "manifest"))
        relations = {}
        for name in resources:
            relation = find_model(relations=models, name=name, path=path, key=("resources", name))
            relations[name] = (relation.database, relation.schema, relation.alias)
        return relations
    if args.dataset is not None and args.manifest is None:
        # a dataset's table is in the connection's own catalog, under the name the spec gives it
        return {name: (None, args.dataset, name) for name in resources}
    raise AirloomError(
        path=path,
        message="A connection read for its relations names them by a manifest or a dataset, one of the two",
        key=("source_kwargs",),
    )


def derive_relation_call(*, spec: DltSpec, project: Project, path: Path) -> SourceCall:
    """
    The relations read out of a destination connection, a resource each: dbt models from the manifest, or tables of
    the dataset. Their inlets are the relations' assets.
    """
    if spec.resources is None:
        raise AirloomError(
            path=path,
            message="A connection read for its relations needs at least one resource",
            key=("resources",),
        )
    try:
        args = RelationsArgs.model_validate(spec.source_kwargs)
    except ValidationError as exc:
        raise AirloomError.from_validation_error(path=path, error=exc, prefix=("source_kwargs",)) from exc
    destination, location = resolve_relation_destination(project=project, name=spec.source, path=path, key=("source",))
    for name, resource in spec.resources.items():
        incremental = resource.hints.incremental if resource.hints is not None else None
        if incremental is not None and not COLUMN_NAME.fullmatch(incremental.cursor_path):
            raise AirloomError(
                path=path,
                message=f"Cursor path {incremental.cursor_path!r} must be a column name to read a relation",
                key=("resources", name, "hints", "incremental", "cursor_path"),
            )
    relations = find_relations(spec=spec, args=args, project=project, path=path)
    return SourceCall(
        source=RELATION_SOURCE,
        source_kwargs={
            "destination": {"name": spec.source, "type": destination.type, "config": destination.config},
            "relations": [
                {
                    "name": name,
                    "database": database,
                    "schema": schema,
                    "table": table,
                    "columns": spec.resources[name].columns,
                }
                for name, (database, schema, table) in relations.items()
            ],
            "chunk_size": args.chunk_size,
        },
        inlets=[
            Asset(location.relation_uri(database=database, schema=schema, table=table))
            for database, schema, table in relations.values()
        ],
    )


def check_resource_names(*, spec: DltSpec, path: Path) -> None:
    """Each resource names a group's pipeline when it is the group's root, so it must pass dlt's pipeline name check."""
    from dlt.common.storages import FileStorage

    for name in spec.resources or {}:
        try:
            FileStorage.validate_file_name_component(name)
        except ValueError as exc:
            raise AirloomError(
                path=path, message=f"Resource {name!r} cannot name a dlt pipeline: {exc}", key=("resources", name)
            ) from exc


def derive_pipeline_prefix(*, spec: DltSpec, local_source: bool) -> str:
    """Pipeline prefix: the source name for a shared source, the DAG ID for a local source."""
    if not local_source:
        return spec.source
    if "." not in spec.dag_id:
        return spec.dag_id
    digest = hashlib.sha256(spec.dag_id.encode("utf-8")).hexdigest()[:8]
    return f"{spec.dag_id.replace('.', '_')}__{digest}"


def check_dlt_default_args(*, spec: DltSpec, defaults: DefaultsSet, project: Project, path: Path) -> None:
    """Reject default_args values that break the generated dlt task graph."""
    checks = {
        "do_xcom_push": (False, "cannot be false"),
        "multiple_outputs": (True, "cannot be true"),
        "render_template_as_native_obj": (False, "cannot be false"),
    }
    for name, (invalid, problem) in checks.items():
        if name in spec.default_args:
            value = spec.default_args[name]
            error_path = path
            error_key: Key = ("default_args", name)
        elif name in defaults.default_args:
            value = defaults.default_args[name]
            error_path = project.path
            assert spec.defaults is not None
            error_key = ("defaults", spec.defaults, "default_args", name)
        else:
            continue
        if value is invalid:
            raise AirloomError(path=error_path, message=f"default_args {name!r} {problem} for kind: dlt", key=error_key)


def build_dlt_dag(*, spec: DltSpec, project: Project, path: Path) -> DAG:
    check_resource_names(spec=spec, path=path)
    connection = project.resolve_connection(spec.source, referenced_from=path, key=("source",))
    local_source = spec.source in spec.connections and connection.is_source
    if connection.is_source:
        connection_key: Key = ("connections", spec.source, "type") if local_source else ("source",)
        call = derive_source_call(spec=spec, connection=connection, path=path, connection_key=connection_key)
    else:
        if spec.loop is not None:
            raise AirloomError(
                path=path,
                message="A loop repeats a dlt source's loads; a relation read has no initial snapshot to continue",
                key=("loop",),
            )
        call = derive_relation_call(spec=spec, project=project, path=path)
    resource_group = (
        None if spec.resources is None else {name: dump_resource(resource) for name, resource in spec.resources.items()}
    )
    defaults = load_spec_defaults(spec=spec, kind="dlt", uses=frozenset({"dlt_config"}), project=project, path=path)
    check_dlt_default_args(spec=spec, defaults=defaults, project=project, path=path)
    dlt_config = {**defaults.dlt_config, **spec.dlt_config}
    own_params = {
        "refresh": Param(
            None,
            type=["null", "string"],
            enum=[None, *REFRESH_MODES],
            description="Reset the pipelines before this run: dlt's refresh mode, passed to pipeline.run",
        )
    }
    resolved, _ = project.resolve_destination(spec.destination, referenced_from=path, key=("destination",))
    # a mapped operator is constructed when its task runs, so its arguments are checked here
    destination, source_settings, dlt_config = check_load_arguments(
        destination={"name": spec.destination, **resolved.model_dump()},
        source_settings=dump_settings(spec.source_settings),
        dlt_config=dlt_config,
    )
    # the operators' one templated argument is refresh, which must reach dlt as None, not "None"
    with create_dag(spec=spec, own_params=own_params, render_native=True, project=project, path=path) as dag:
        load: dict[str, Any] = {
            "source": call.source,
            "source_kwargs": call.source_kwargs,
            "source_section": call.source_section,
            "resource_group": resource_group,
            "destination": destination,
            "dataset_name": spec.dataset,
            "source_settings": source_settings,
            "dlt_config": dlt_config,
            "refresh": "{{ params.refresh }}",
            "inlets": list(call.inlets),
            "outlets": derive_outlets(destination=destination, dataset_name=spec.dataset),
        }
        pipeline_prefix = derive_pipeline_prefix(spec=spec, local_source=local_source)
        if spec.loop is None:
            add_load_tasks(load=load, pipeline_prefix=pipeline_prefix)
        else:

            @task_group(group_id=LOOP_TASK_GROUP)
            def load_loop() -> None:
                add_load_tasks(load=load, pipeline_prefix=pipeline_prefix)

            load_loop.loop(max_iterations=spec.loop.max_iterations, until=is_snapshot_complete)
            gate: Any = dag.get_task(f"{LOOP_TASK_GROUP}.{is_snapshot_complete.__name__}")
            # the mapped load is skipped when the source has one group; the gate must still decide
            gate.trigger_rule = TriggerRule.NONE_FAILED
            if spec.loop.executor is not None:
                gate.executor = spec.loop.executor
            if spec.loop.queue is not None:
                gate.queue = spec.loop.queue
    return dag


def add_load_tasks(*, load: dict[str, Any], pipeline_prefix: str) -> tuple[DltDecomposeOperator, Any]:
    """The first group's task and the task mapped over the other groups, in the current DAG or task group."""
    # the mapped task is Any: the Task SDK exports no public type for a mapped operator
    # the first group loads alone, creating the dataset and dlt's own tables, and hands the others on
    first = DltDecomposeOperator(task_id="load_first", pipeline_prefix=pipeline_prefix, **load)
    # each other group's resources and pipeline are what the first task returns
    shared = {name: value for name, value in load.items() if name != "resource_group"}
    rest = DltSourceOperator.partial(task_id="load", map_index_template=GROUP_LABEL, **shared).expand_kwargs(
        first.output
    )
    return first, rest

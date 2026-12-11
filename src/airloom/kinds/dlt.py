"""`kind: dlt`: one DltResourceOperator task per declared group of tables."""

from __future__ import annotations

from pathlib import Path

from airflow.sdk import DAG

from airloom.errors import AirloomError
from airloom.kinds.common import build_default_args, build_tags
from airloom.operators import DltResourceOperator
from airloom.project import Project, import_attribute
from airloom.spec import DltSpec


def derive_pipeline_name(*, source_name: str, task_name: str) -> str:
    return f"{source_name}__{task_name}"


def check_dlt_spec(*, spec: DltSpec, path: Path) -> None:
    declared: dict[str, str] = {}
    for task_name, task in spec.tasks.items():
        for table in task.tables:
            if table in declared:
                raise AirloomError(
                    path=path, message=f"Table {table!r} is in tasks {declared[table]!r} and {task_name!r}"
                )
            declared[table] = task_name
    if unknown := sorted(set(spec.tables) - set(declared)):
        raise AirloomError(path=path, message=f"Tables {unknown} are configured but not in any task")
    if spec.bootstrap is not None and spec.bootstrap not in spec.tasks:
        raise AirloomError(path=path, message=f"Bootstrap task {spec.bootstrap!r} is not declared in tasks")


def build_dlt_dag(*, spec: DltSpec, project: Project, path: Path) -> DAG:
    check_dlt_spec(spec=spec, path=path)
    source_path = project.resolve_source(spec.source, referenced_from=path)
    try:
        import_attribute(source_path)
    except (ImportError, AttributeError) as exc:
        raise AirloomError(path=path, message=f"Cannot import source {source_path!r}: {exc}") from exc
    destination = spec.destination.model_dump()

    with DAG(
        dag_id=spec.dag_id,
        schedule=spec.schedule,
        description=spec.description,
        tags=build_tags(spec=spec, project=project, path=path),
        default_args=build_default_args(spec=spec, project=project, path=path),
    ) as dag:
        tasks = {
            task_name: DltResourceOperator(
                task_id=task_name,
                source=source_path,
                source_kwargs=spec.source_kwargs,
                tables=task.tables,
                pipeline_name=derive_pipeline_name(source_name=spec.source, task_name=task_name),
                destination=destination,
                dataset_name=spec.dataset,
                asset_uris={t: uri for t in task.tables if t in spec.tables and (uri := spec.tables[t].asset_uri)},
            )
            for task_name, task in spec.tasks.items()
        }
        if spec.bootstrap is not None:
            first = tasks[spec.bootstrap]
            for task_name, task in tasks.items():
                if task_name != spec.bootstrap:
                    first >> task
    return dag

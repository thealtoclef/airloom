"""`kind: dlt`: one DltResourceOperator task per table of a source."""

from __future__ import annotations

from pathlib import Path

from airflow.sdk import DAG

from airloom.errors import AirloomError
from airloom.kinds.load import LoadTask, build_load_dag, derive_pipeline_name
from airloom.project import Project, import_attribute
from airloom.spec import DltSpec


def build_dlt_dag(*, spec: DltSpec, project: Project, path: Path) -> DAG:
    if spec.bootstrap is not None and spec.bootstrap not in spec.tables:
        raise AirloomError(
            path=path, message=f"Bootstrap table {spec.bootstrap!r} is not declared in tables", key=("bootstrap",)
        )
    source_path = project.resolve_source(spec.source, referenced_from=path)
    try:
        import_attribute(source_path)
    except (ImportError, AttributeError) as exc:
        raise AirloomError(path=path, message=f"Cannot import source {source_path!r}: {exc}", key=("source",)) from exc

    source_secrets = {name: ref.model_dump() for name, ref in spec.source_secrets.items()}
    tasks = [
        LoadTask(
            task_id=table,
            table=table,
            pipeline_name=derive_pipeline_name(source_name=spec.source, table=table),
            source=source_path,
            source_kwargs=spec.source_kwargs,
            source_secrets=source_secrets,
            table_spec=table_spec,
        )
        for table, table_spec in spec.tables.items()
    ]
    dag, operators = build_load_dag(spec=spec, kind="dlt", tasks=tasks, project=project, path=path)
    if spec.bootstrap is not None:
        first = operators[spec.bootstrap]
        for table, operator in operators.items():
            if table != spec.bootstrap:
                first >> operator
    return dag

"""`kind: dlt`: one DltResourceOperator task per table."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from airflow.sdk import DAG, Param
from airflow.sdk.definitions.param import ParamsDict
from pydantic import BaseModel

from airloom.errors import AirloomError
from airloom.kinds.common import build_default_args, build_schedule, build_tags
from airloom.operators import DltResourceOperator
from airloom.operators.dlt import REFRESH_MODES
from airloom.project import Project, import_attribute
from airloom.spec import DltSpec


def derive_pipeline_name(*, source_name: str, table: str) -> str:
    return f"{source_name}__{table}"


def dump_settings(settings: BaseModel | None) -> dict[str, Any] | None:
    return None if settings is None else settings.model_dump(exclude_none=True)


def build_dlt_config(*, spec: DltSpec, project: Project, path: Path) -> dict[str, Any]:
    config: dict[str, Any] = dict(spec.dlt_config)
    if spec.defaults is not None:
        defaults = project.load_defaults(spec.defaults, referenced_from=path).dlt_config
        if both := sorted(set(defaults) & set(config)):
            raise AirloomError(
                path=path,
                message=f"dlt_config keys {both} are set in both the spec and defaults set {spec.defaults!r}",
                key=("dlt_config", both[0]),
            )
        config |= defaults
    return config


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
    dlt_config = build_dlt_config(spec=spec, project=project, path=path)

    with DAG(
        dag_id=spec.dag_id,
        schedule=build_schedule(spec=spec, path=path),
        description=spec.description,
        tags=build_tags(spec=spec, project=project, path=path),
        default_args=build_default_args(spec=spec, project=project, path=path),
        params=ParamsDict(
            {
                "refresh": Param(
                    None,
                    type=["null", "string"],
                    enum=[None, *REFRESH_MODES],
                    description="Reset the pipelines before this run: dlt's refresh mode, passed to pipeline.run",
                )
            }
        ),
        # so that a null refresh reaches dlt as None, not as the string "None"
        render_template_as_native_obj=True,
    ) as dag:
        tasks = {
            table: DltResourceOperator(
                task_id=table,
                source=source_path,
                source_kwargs=spec.source_kwargs,
                table=table,
                pipeline_name=derive_pipeline_name(source_name=spec.source, table=table),
                source_secrets={name: ref.model_dump() for name, ref in spec.source_secrets.items()},
                destination=spec.destination.model_dump(),
                staging=spec.staging.model_dump() if spec.staging is not None else None,
                dataset_name=spec.dataset,
                asset_uri=table_spec.asset_uri,
                hints=dump_settings(table_spec.hints),
                adapters=table_spec.adapters,
                source_settings=dump_settings(spec.source_settings),
                dlt_config=dlt_config,
                refresh="{{ params.refresh }}",
            )
            for table, table_spec in spec.tables.items()
        }
        if spec.bootstrap is not None:
            first = tasks[spec.bootstrap]
            for table, task in tasks.items():
                if table != spec.bootstrap:
                    first >> task
    return dag

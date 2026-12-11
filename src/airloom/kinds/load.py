"""What every kind that loads tables with dlt shares: one DltResourceOperator task per table, and a `refresh` param."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from airflow.sdk import DAG, Asset, Param
from pydantic import BaseModel

from airloom.kinds.common import create_dag, load_spec_defaults, merge_disjoint
from airloom.operators import DltResourceOperator
from airloom.operators.dlt import REFRESH_MODES
from airloom.project import Project
from airloom.spec import LoadSpecBase, TableSpec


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


def build_load_dag(
    *, spec: LoadSpecBase, kind: str, tasks: Sequence[LoadTask], project: Project, path: Path
) -> tuple[DAG, dict[str, DltResourceOperator]]:
    defaults = load_spec_defaults(spec=spec, kind=kind, uses=frozenset({"dlt_config"}), project=project, path=path)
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
                destination=spec.destination.model_dump(),
                staging=spec.staging.model_dump() if spec.staging is not None else None,
                dataset_name=spec.dataset,
                asset_uri=task.table_spec.asset_uri,
                hints=dump_settings(task.table_spec.hints),
                adapters=task.table_spec.adapters,
                source_settings=dump_settings(spec.source_settings),
                dlt_config=dlt_config,
                refresh="{{ params.refresh }}",
                inlets=list(task.inlets),
            )
            for task in tasks
        }
    return dag, operators

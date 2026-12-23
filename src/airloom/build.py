"""Build one DAG from one spec file. Pure: reads only bundle files and imports referenced code."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

from airflow.sdk import DAG
from pydantic import BaseModel, ValidationError

from airloom.errors import AirloomError
from airloom.kinds import build_dbt_dag, build_dlt_dag
from airloom.project import Project, read_yaml
from airloom.spec import DagSpecBase, DbtSpec, DltSpec

# explicit registry: a new kind is added here, never discovered
KINDS: dict[str, tuple[type[BaseModel], Callable[..., DAG]]] = {
    "dlt": (DltSpec, build_dlt_dag),
    "dbt": (DbtSpec, build_dbt_dag),
}


def build_dag(*, spec_path: Path, project: Project) -> DAG:
    raw = read_yaml(spec_path)
    if not isinstance(raw, dict):
        raise AirloomError(path=spec_path, message="A spec must be a mapping")
    kind = raw.get("kind")
    if kind not in KINDS:
        raise AirloomError(
            path=spec_path, message=f"Unknown kind {kind!r}; known kinds: {sorted(KINDS)}", key=("kind",)
        )
    model, builder = KINDS[kind]
    try:
        spec = model.model_validate(raw)
    except ValidationError as exc:
        raise AirloomError.from_validation_error(path=spec_path, error=exc) from exc
    if not isinstance(spec, DagSpecBase):
        raise AirloomError(path=spec_path, message=f"Spec kind {kind!r} has an invalid model")
    scoped_project = project.with_spec_connections(path=spec_path, connections=spec.connections)
    return builder(spec=spec, project=scoped_project, path=spec_path)

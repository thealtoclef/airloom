"""Strict pydantic models for the project file, defaults sets, environments and DAG specs."""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

IMPORT_PATH_PATTERN = r"^[A-Za-z_][\w.]*:[A-Za-z_][\w.]*$"
IDENTIFIER_PATTERN = r"^[A-Za-z_][A-Za-z0-9_]*$"

ImportPath = Annotated[str, StringConstraints(pattern=IMPORT_PATH_PATTERN)]
Identifier = Annotated[str, StringConstraints(pattern=IDENTIFIER_PATTERN)]
DagId = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_.\-]+$", max_length=250)]


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class ProjectFile(StrictModel):
    """`airloom.yaml`: explicit registry of environments, defaults sets and import-path aliases."""

    environments: list[Identifier] = Field(min_length=1)
    defaults: dict[Identifier, str] = Field(default_factory=dict)
    sources: dict[Identifier, ImportPath] = Field(default_factory=dict)
    callables: dict[Identifier, ImportPath] = Field(default_factory=dict)


class DefaultsSet(StrictModel):
    """A named set of task defaults that a spec opts into with `defaults: <name>`."""

    retries: int | None = Field(default=None, ge=0)
    retry_delay_seconds: int | None = Field(default=None, ge=0)
    pool: str | None = None
    on_failure_callback: Identifier | None = None
    tags: list[str] = Field(default_factory=list)


class Destination(StrictModel):
    """A warehouse destination as declared in `envs/<environment>.yaml`."""

    type: Literal["duckdb"]
    project: str = Field(min_length=1)
    location: str = Field(min_length=1)


class TaskSpec(StrictModel):
    tables: list[Identifier] = Field(min_length=1)


class TableSpec(StrictModel):
    asset_uri: str | None = None


class DagSpecBase(StrictModel):
    dag_id: DagId
    owner: str = Field(min_length=1)
    defaults: Identifier | None = None
    description: str | None = None
    tags: list[str] = Field(default_factory=list)


class DltSpec(DagSpecBase):
    kind: Literal["dlt"]
    schedule: str | None = None
    source: Identifier
    source_kwargs: dict[str, Any] = Field(default_factory=dict)
    destination: Destination
    dataset: Identifier
    tasks: dict[Identifier, TaskSpec] = Field(min_length=1)
    tables: dict[Identifier, TableSpec] = Field(default_factory=dict)
    bootstrap: Identifier | None = None


class DbtSpec(DagSpecBase):
    kind: Literal["dbt"]
    project_name: Identifier
    manifest: str = Field(min_length=1)
    project_dir: str = Field(min_length=1)
    profiles_yml: str = Field(min_length=1)
    profile: str = Field(min_length=1)
    target: str = Field(min_length=1)
    dbt_executable: str = Field(min_length=1)
    schedule_on: list[str] = Field(default_factory=list)

"""Strict pydantic models for the project file, defaults sets, environments and DAG specs."""

from __future__ import annotations

import string
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator, model_validator

IMPORT_PATH_PATTERN = r"^[A-Za-z_][\w.]*:[A-Za-z_][\w.]*$"
IDENTIFIER_PATTERN = r"^[A-Za-z_][A-Za-z0-9_]*$"

ImportPath = Annotated[str, StringConstraints(pattern=IMPORT_PATH_PATTERN)]
Identifier = Annotated[str, StringConstraints(pattern=IDENTIFIER_PATTERN)]
DagId = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_.\-]+$", max_length=250)]
DltConfigKey = Annotated[str, StringConstraints(pattern=r"^[A-Za-z_][\w]*(\.[A-Za-z_][\w]*)+$")]
DltConfigValue = str | int | float | bool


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

    default_args: dict[str, Any] = Field(default_factory=dict)
    tags: list[str] = Field(default_factory=list)
    dlt_config: dict[DltConfigKey, DltConfigValue] = Field(default_factory=dict)


class DestinationSpec(StrictModel):
    """A dlt destination by name, the arguments of its factory, and the asset URI template of its tables."""

    type: str = Field(min_length=1)
    config: dict[str, Any] = Field(default_factory=dict)
    asset_uri: str = Field(min_length=1)

    @field_validator("asset_uri")
    @classmethod
    def check_asset_uri(cls, value: str) -> str:
        fields = {name for _, name, _, _ in string.Formatter().parse(value) if name is not None}
        if fields != {"dataset", "table"}:
            raise ValueError("asset_uri must contain exactly the fields {dataset} and {table}")
        return value


class StagingSpec(StrictModel):
    """A dlt staging destination by name and the arguments of its factory."""

    type: str = Field(min_length=1)
    config: dict[str, Any] = Field(default_factory=dict)


class EnvSecret(StrictModel):
    """A worker environment variable, read in `execute()`."""

    env: str = Field(min_length=1)


class ConnectionSecret(StrictModel):
    """One field of an Airflow Connection, read through the Task SDK in `execute()`."""

    connection: str = Field(min_length=1)
    field: Literal["login", "password", "host", "port", "schema"]


SecretRef = EnvSecret | ConnectionSecret


WriteDisposition = Literal["skip", "append", "replace", "merge"]
SchemaContractMode = Literal["evolve", "discard_value", "freeze", "discard_row"]
SchemaContract = SchemaContractMode | dict[Literal["tables", "columns", "data_type"], SchemaContractMode]


class TableHints(StrictModel):
    """Arguments of dlt's `resource.apply_hints`, under dlt's names."""

    table_name: Identifier | None = None
    write_disposition: WriteDisposition | dict[str, Any] | None = None
    primary_key: str | list[str] | None = None
    merge_key: str | list[str] | None = None
    columns: dict[str, dict[str, Any]] | None = None
    schema_contract: SchemaContract | None = None


class SourceSettings(StrictModel):
    """Attributes set on the dlt source object."""

    max_table_nesting: int | None = Field(default=None, ge=0)
    root_key: bool | None = None
    schema_contract: SchemaContract | None = None


class TableSpec(StrictModel):
    asset_uri: str | None = None
    hints: TableHints | None = None
    adapters: dict[Identifier, dict[str, Any]] = Field(default_factory=dict)


class ScheduleSpec(StrictModel):
    """A cron with its timezone, upstream asset URIs, or both."""

    cron: str | None = None
    timezone: str | None = None
    assets: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def check_parts(self) -> ScheduleSpec:
        if (self.cron is None) != (self.timezone is None):
            raise ValueError("A schedule's cron and timezone are set together")
        if self.cron is None and not self.assets:
            raise ValueError("A schedule needs a cron with a timezone, assets, or both")
        return self


class DagSpecBase(StrictModel):
    dag_id: DagId
    owner: str = Field(min_length=1)
    defaults: Identifier | None = None
    description: str | None = None
    tags: list[str] = Field(default_factory=list)
    schedule: ScheduleSpec | None = None


class DltSpec(DagSpecBase):
    kind: Literal["dlt"]
    source: Identifier
    source_kwargs: dict[str, Any] = Field(default_factory=dict)
    source_secrets: dict[Identifier, SecretRef] = Field(default_factory=dict)
    source_settings: SourceSettings | None = None
    destination: DestinationSpec
    staging: StagingSpec | None = None
    dataset: Identifier
    tables: dict[Identifier, TableSpec] = Field(min_length=1)
    bootstrap: Identifier | None = None
    dlt_config: dict[DltConfigKey, DltConfigValue] = Field(default_factory=dict)


class DbtSpec(DagSpecBase):
    kind: Literal["dbt"]
    project_name: Identifier
    manifest: str = Field(min_length=1)
    project_dir: str = Field(min_length=1)
    profiles_yml: str = Field(min_length=1)
    profile: str = Field(min_length=1)
    target: str = Field(min_length=1)
    dbt_executable: str = Field(min_length=1)

"""Strict pydantic models for the project file, defaults sets, environments and DAG specs."""

from __future__ import annotations

import string
from collections.abc import Set as AbstractSet
from typing import Annotated, Any, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, StringConstraints, model_validator

IMPORT_PATH_PATTERN = r"^[A-Za-z_][\w.]*:[A-Za-z_][\w.]*$"
IDENTIFIER_PATTERN = r"^[A-Za-z_][A-Za-z0-9_]*$"

ImportPath = Annotated[str, StringConstraints(pattern=IMPORT_PATH_PATTERN)]
Identifier = Annotated[str, StringConstraints(pattern=IDENTIFIER_PATTERN)]
DagId = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_.\-]+$", max_length=250)]
DltConfigKey = Annotated[str, StringConstraints(pattern=r"^[A-Za-z_][\w]*(\.[A-Za-z_][\w]*)+$")]
DltConfigValue = str | int | float | bool


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


def check_template_fields(
    template: str, *, required: AbstractSet[str], optional: AbstractSet[str] = frozenset()
) -> str:
    fields = {name for _, name, _, _ in string.Formatter().parse(template) if name is not None}
    if not required <= fields <= required | optional:
        expected = " and ".join(f"{{{name}}}" for name in sorted(required))
        extra = "".join(f", optionally {{{name}}}" for name in sorted(optional))
        raise ValueError(f"Template must contain the fields {expected}{extra}, and no others")
    return template


ModelAssetUri = Annotated[
    str,
    AfterValidator(lambda value: check_template_fields(value, required={"dataset", "table"}, optional={"database"})),
]


# task arguments airloom derives from the spec, or that would detach a task from its DAG
RESERVED_TASK_ARGS = frozenset({"task_id", "owner", "outlets", "inlets", "params", "dag", "task_group"})
# arguments airloom sets on every Cosmos task: full_refresh from the DAG's param, emit_datasets off because outlets
# come from the manifest, vars from dbt_vars
RESERVED_OPERATOR_ARGS = RESERVED_TASK_ARGS | {"full_refresh", "emit_datasets", "vars"}


def check_operator_args(value: dict[str, Any]) -> dict[str, Any]:
    if reserved := sorted(set(value) & RESERVED_OPERATOR_ARGS):
        raise ValueError(f"operator_args {reserved} are set by airloom")
    return value


OperatorArgs = Annotated[dict[str, Any], AfterValidator(check_operator_args)]


class CosmosDefaults(StrictModel):
    """Cosmos settings shared by `kind: dbt` DAGs, under Cosmos's names."""

    execution_mode: str | None = None
    operator_args: OperatorArgs = Field(default_factory=dict)


class DefaultsSet(StrictModel):
    """A named set of task defaults that a spec opts into with `defaults: <name>`."""

    default_args: dict[str, Any] = Field(default_factory=dict)
    tags: list[str] = Field(default_factory=list)
    dlt_config: dict[DltConfigKey, DltConfigValue] = Field(default_factory=dict)
    cosmos: CosmosDefaults | None = None


class ProjectFile(StrictModel):
    """
    `airloom.yaml`: the aliases specs name sources and callables by, the defaults sets, and each environment's values.

    A spec reads an environment's values as `${env.<key>}`; the importer is bound to one environment.
    """

    sources: dict[Identifier, ImportPath] = Field(default_factory=dict)
    callables: dict[Identifier, ImportPath] = Field(default_factory=dict)
    defaults: dict[Identifier, DefaultsSet] = Field(default_factory=dict)
    environments: dict[Identifier, dict[str, Any]] = Field(min_length=1)


class StagingSpec(StrictModel):
    """A dlt staging destination by name and the arguments of its factory."""

    type: str = Field(min_length=1)
    config: dict[str, Any] = Field(default_factory=dict)


class DestinationSpec(StrictModel):
    """
    A dlt destination by name, the arguments of its factory, and the asset URI template of its tables.

    `{database}` is filled only from a dbt manifest; a dlt load into a destination whose template has it is an error.
    """

    type: str = Field(min_length=1)
    config: dict[str, Any] = Field(default_factory=dict)
    # where dlt stages files before loading them into this destination, part of how it is reached
    staging: StagingSpec | None = None
    asset_uri: ModelAssetUri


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


class IncrementalHint(StrictModel):
    """Arguments of `dlt.sources.incremental`, as dlt's `IncrementalArgs`; an unset argument keeps dlt's default."""

    cursor_path: str = Field(min_length=1)
    initial_value: Any = None
    end_value: Any = None
    last_value_func: Literal["max", "min"] | None = None
    primary_key: str | list[str] | None = None
    row_order: Literal["asc", "desc"] | None = None
    on_cursor_value_missing: Literal["raise", "include", "exclude"] | None = None
    lag: float | None = Field(default=None, ge=0)
    range_start: Literal["open", "closed"] | None = None
    range_end: Literal["open", "closed"] | None = None


class TableHints(StrictModel):
    """Arguments of dlt's `resource.apply_hints`, under dlt's names."""

    table_name: Identifier | None = None
    write_disposition: WriteDisposition | dict[str, Any] | None = None
    primary_key: str | list[str] | None = None
    merge_key: str | list[str] | None = None
    columns: dict[str, dict[str, Any]] | None = None
    schema_contract: SchemaContract | None = None
    incremental: IncrementalHint | None = None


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
    # arguments of Airflow's Param: default, description and JSON Schema keywords
    params: dict[Identifier, dict[str, Any]] = Field(default_factory=dict)


class LoadSpecBase(DagSpecBase):
    """What every kind that loads tables with dlt shares: where to, and how."""

    source_settings: SourceSettings | None = None
    destination: DestinationSpec
    dataset: Identifier
    dlt_config: dict[DltConfigKey, DltConfigValue] = Field(default_factory=dict)


class DltSpec(LoadSpecBase):
    kind: Literal["dlt"]
    source: Identifier
    source_kwargs: dict[str, Any] = Field(default_factory=dict)
    source_secrets: dict[Identifier, SecretRef] = Field(default_factory=dict)
    tables: dict[Identifier, TableSpec] = Field(min_length=1)
    bootstrap: Identifier | None = None


class ModelSpec(TableSpec):
    columns: list[str] | None = Field(default=None, min_length=1)


class ReverseEtlSpec(LoadSpecBase):
    kind: Literal["reverse_etl"]
    manifest: str = Field(min_length=1)
    warehouse: DestinationSpec
    models: dict[Identifier, ModelSpec] = Field(min_length=1)
    chunk_size: int = Field(default=50_000, gt=0)


class DbtSpec(DagSpecBase):
    kind: Literal["dbt"]
    project_name: Identifier
    manifest: str = Field(min_length=1)
    project_dir: str = Field(min_length=1)
    profiles_yml: str = Field(min_length=1)
    profile: str = Field(min_length=1)
    target: str = Field(min_length=1)
    dbt_executable: str = Field(min_length=1)
    asset_uri: ModelAssetUri
    execution_mode: str | None = None
    operator_args: OperatorArgs = Field(default_factory=dict)
    select: list[str] = Field(default_factory=list)
    exclude: list[str] = Field(default_factory=list)
    test_behavior: str | None = None
    test_indirect_selection: str | None = None
    dbt_vars: dict[str, Any] = Field(default_factory=dict)
    on_warning_callback: Identifier | None = None

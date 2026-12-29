"""Strict pydantic models for the project file, its connections and defaults sets, and DAG specs."""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, StringConstraints, field_validator, model_validator

IMPORT_PATH_PATTERN = r"^[A-Za-z_][\w.]*:[A-Za-z_][\w.]*$"
IDENTIFIER_PATTERN = r"^[A-Za-z_][A-Za-z0-9_]*$"

ImportPath = Annotated[str, StringConstraints(pattern=IMPORT_PATH_PATTERN)]
Identifier = Annotated[str, StringConstraints(pattern=IDENTIFIER_PATTERN)]
DagId = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_.\-]+$", max_length=250)]
DltConfigKey = Annotated[str, StringConstraints(pattern=r"^[A-Za-z_][\w]*(\.[A-Za-z_][\w]*)+$")]
DltConfigValue = str | int | float | bool


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


# task arguments airloom derives from the spec, or that would detach a task from its DAG or duplicate its defaults
RESERVED_TASK_ARGS = frozenset({"task_id", "owner", "outlets", "inlets", "params", "dag", "task_group", "default_args"})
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


class StagingSpec(StrictModel):
    """A dlt staging destination by name and the arguments of its factory."""

    type: str = Field(min_length=1)
    config: dict[str, Any] = Field(default_factory=dict)


class DestinationSpec(StrictModel):
    """
    A dlt destination type, the arguments of its factory, and where dlt stages files before loading into it.

    Its tables' asset URIs are derived from `type` and `config`, so `config` names where it keeps its tables.
    """

    type: str = Field(min_length=1)
    config: dict[str, Any] = Field(default_factory=dict)
    staging: StagingSpec | None = None


class NamedDestination(DestinationSpec):
    """A destination under its connection's name, which dlt takes as the destination's name."""

    name: Identifier


class ConnectionSpec(StrictModel):
    """
    A system specs read from or write to, by its dlt `type` and the `config` dlt takes for it; a spec gives it its
    role.

    A `type` that is an import path (`module:attribute`) is a `@dlt.source`, called with `config` as its arguments
    and the connection's name as its config section. Any other `type` is a dlt destination type, built with
    `config` as its factory's arguments and `staging` as its staging destination; its tables' asset URIs are
    derived from `type` and `config`, and a destination that holds relations can also be read from.

    airloom resolves no secret: dlt reads a connection's secrets from its own providers, under the connection's
    name (`SOURCES__<NAME>__...`, `DESTINATION__<NAME>__...`).
    """

    type: str = Field(min_length=1)
    config: dict[str, Any] = Field(default_factory=dict)
    staging: StagingSpec | None = None

    @property
    def is_source(self) -> bool:
        return ":" in self.type


class ProjectFile(StrictModel):
    """
    `airloom.yaml`: the connections and callables specs name, and the defaults sets they opt into.

    A connection's name is also its dlt config section, which dlt reads its secrets under.
    """

    connections: dict[Identifier, ConnectionSpec] = Field(default_factory=dict)
    callables: dict[Identifier, ImportPath] = Field(default_factory=dict)
    defaults: dict[Identifier, DefaultsSet] = Field(default_factory=dict)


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


class ResourceSpec(StrictModel):
    """dlt's hints and destination adapters for one resource."""

    hints: TableHints | None = None
    adapters: dict[Identifier, dict[str, Any]] = Field(default_factory=dict)


class DltResourceSpec(ResourceSpec):
    """A resource a spec loads; `columns` selects the columns of a relation read."""

    columns: list[str] | None = Field(default=None, min_length=1)


class RelationsArgs(StrictModel):
    """
    The `source_kwargs` of a connection read for its relations: dbt models by name, from a manifest pinned in the
    bundle, or the tables of one dataset in the connection's own catalog.
    """

    manifest: str | None = Field(default=None, min_length=1)
    dataset: Identifier | None = None
    chunk_size: int = Field(default=50_000, gt=0)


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
    # connections used only by this DAG, under the same names and shape as the project file's connections
    connections: dict[Identifier, ConnectionSpec] = Field(default_factory=dict)
    # Airflow's BaseOperator arguments for this DAG, override the selected defaults set
    default_args: dict[str, Any] = Field(default_factory=dict)
    # Airflow's BaseOperator executor_config for this DAG; shorthand for default_args.executor_config
    executor_config: dict[str, Any] = Field(default_factory=dict)


class DltLoopSpec(StrictModel):
    """Repeat a dlt DAG's load while a pipeline's last run left an initial snapshot for its next run."""

    # Airflow requires an upper bound; reaching it with a snapshot pending ends the DAG run, the next continues it
    max_iterations: int = Field(gt=0)
    # the gate task that decides whether to continue runs on this executor and queue when set
    executor: str | None = None
    queue: str | None = None


class DltSpec(DagSpecBase):
    """Resources loaded with dlt from a source connection into a destination connection's dataset."""

    kind: Literal["dlt"]
    source: Identifier
    source_kwargs: dict[str, Any] = Field(default_factory=dict)
    source_settings: SourceSettings | None = None
    destination: Identifier
    dataset: Identifier
    dlt_config: dict[DltConfigKey, DltConfigValue] = Field(default_factory=dict)
    # keyed by the source's own resource names, which dlt checks when the DAG is built
    # omitted for a dlt source: all of the source's resources; required for a relation read
    resources: dict[str, DltResourceSpec] | None = Field(default=None, min_length=1)
    loop: DltLoopSpec | None = None

    @field_validator("resources")
    @classmethod
    def check_resources(cls, value: dict[str, DltResourceSpec] | None) -> dict[str, DltResourceSpec]:
        if value is None:
            raise ValueError("Resources must be a mapping when set; omit the key to load every resource")
        return value


class DbtSpec(DagSpecBase):
    kind: Literal["dbt"]
    project_name: Identifier
    manifest: str = Field(min_length=1)
    project_dir: str = Field(min_length=1)
    profiles_yml: str = Field(min_length=1)
    profile: str = Field(min_length=1)
    target: str = Field(min_length=1)
    dbt_executable: str = Field(min_length=1)
    # the connection dbt builds its relations in, which names their assets
    connection: Identifier
    execution_mode: str | None = None
    operator_args: OperatorArgs = Field(default_factory=dict)
    select: list[str] = Field(default_factory=list)
    exclude: list[str] = Field(default_factory=list)
    test_behavior: str | None = None
    test_indirect_selection: str | None = None
    dbt_vars: dict[str, Any] = Field(default_factory=dict)
    on_warning_callback: Identifier | None = None

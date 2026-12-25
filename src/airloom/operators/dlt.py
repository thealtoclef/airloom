"""The dlt operators behind `kind: dlt`, also usable from native YAML Dags. All I/O happens in `execute()`."""

from __future__ import annotations

import tempfile
from collections.abc import Mapping
from typing import Any, Literal, get_args

from airflow.sdk import Asset, AssetAlias, BaseOperator, LoopDecision, TriggerRule
from airflow.sdk.exceptions import AirflowFailException

from airloom.assets import locate_destination
from airloom.spec import NamedDestination, ResourceSpec, SourceSettings

# progress goes to stdout, which the Airflow 3 task supervisor captures into the task log
PROGRESS_LOG_SECONDS = 30
# the run settings of dlt's Airflow helper; staging tables are not truncated because every group of a source's
# resources is its own task, and those tasks load in parallel
RUN_CONFIG = {
    "data_writer.buffer_max_items": 1000,
    "load.raise_on_failed_jobs": True,
    "destination.truncate_tables_on_staging_destination_before_load": False,
}


# the XCom key a load inside a loop reports, true when its pipeline's last run left an initial snapshot for the next
SNAPSHOT_PENDING_KEY = "snapshot_pending"


RefreshMode = Literal["drop_sources", "drop_resources", "drop_data"]
REFRESH_MODES: tuple[RefreshMode, ...] = get_args(RefreshMode)


def parse_refresh_mode(value: object) -> RefreshMode | None:
    if value is None:
        return None
    for mode in REFRESH_MODES:
        if value == mode:
            return mode
    raise ValueError(f"Refresh {value!r} is not one of {list(REFRESH_MODES)}")


def check_adapters(adapters: Mapping[str, Any]) -> None:
    from dlt.destinations import adapters as dlt_adapters

    if unknown := sorted(name for name in adapters if not hasattr(dlt_adapters, f"{name}_adapter")):
        raise ValueError(f"dlt has no adapters {unknown}")


def check_resource_group(resource_group: Mapping[str, Mapping[str, Any] | None]) -> dict[str, dict[str, Any]]:
    """Each resource's hints and adapters, validated as dlt takes them."""
    if not resource_group:
        raise ValueError("A dlt task loads one or more resources")
    specs = {name: ResourceSpec.model_validate(spec or {}) for name, spec in resource_group.items()}
    for spec in specs.values():
        check_adapters(spec.adapters)
    return {name: spec.model_dump(exclude_defaults=True) for name, spec in specs.items()}


def check_load_arguments(
    *,
    destination: Mapping[str, Any],
    source_settings: Mapping[str, Any] | None,
    dlt_config: Mapping[str, Any] | None,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """The destination, source settings and dlt config of a load, validated as dlt takes them."""
    if reserved := sorted(set(dlt_config or {}) & set(RUN_CONFIG)):
        raise ValueError(f"dlt_config keys {reserved} are set by the operator itself")
    return (
        NamedDestination.model_validate(destination).model_dump(),
        SourceSettings.model_validate(source_settings or {}).model_dump(exclude_none=True),
        dict(dlt_config or {}),
    )


def call_source(*, source: str, source_section: str | None, source_kwargs: Mapping[str, Any]) -> Any:
    """Call the source with its arguments, reading its config and secrets in its section, its own when None."""
    from airloom.project import import_attribute

    factory = import_attribute(source)
    if source_section is not None:
        factory = factory.with_args(section=source_section)
    return factory(**source_kwargs)


def find_roots(group: Any) -> list[str]:
    """The resources a group of linked resources hangs off, selected or not: those no other resource feeds."""
    edges = group.resources.selected_dag
    fed = {child for parent, child in edges if parent != child}
    return sorted({name for edge in edges for name in edge} - fed)


def derive_outlets(*, destination: Mapping[str, Any], dataset_name: str) -> list[AssetAlias]:
    """The alias a load emits its tables' asset events through, named after the dataset; none for a sink."""
    location = locate_destination(destination)
    return [] if location is None else [AssetAlias(location.dataset_uri(dataset_name))]


def is_snapshot_complete(*, loop: Any) -> LoopDecision:
    """
    Stop the loop once no load of the iteration left an initial snapshot for the next. At the last iteration it
    stops with the snapshot pending: the loads committed their progress and the next DAG run continues it.
    """
    # no result means check_snapshot did not run: stopping would pass an unknown snapshot as complete
    if loop.result is None:
        raise AirflowFailException("The snapshot check returned no result for this iteration")
    if not loop.result:
        return LoopDecision(stop=True)
    if loop.index >= loop.max_iterations:
        return LoopDecision(stop=True, reason="An initial snapshot continues in the next DAG run")
    return LoopDecision(stop=False, reason="An initial snapshot continues in the next iteration")


def list_written_tables(pipeline: Any) -> list[str]:
    """The tables the pipeline's last run extracted rows into, without dlt's own; nested tables are their parent's."""
    own = set(pipeline.default_schema.dlt_table_names())
    written = {
        table
        for metrics in pipeline.last_trace.last_extract_info.metrics.values()
        for step in metrics
        for table in step["table_metrics"]
    }
    return sorted(written - own)


class DltLoadOperator(BaseOperator):
    """
    Load groups of a dlt source's resources, each under its own pipeline with a schema of the same name.

    With a schema named after the source, a fresh worker would restore the newest version written by any task of
    that source, including other tasks' tables. dlt extracts a transformer with its parents, so groups that share
    no parent, as dlt's `decompose("scc")` splits a source, extract each resource once.

    The outlet is an asset alias named after the dataset, and each table a run writes is an asset event through
    it, named by where the destination keeps the table: a resource writes the tables it routes its items to, which
    a spec cannot list. A sink keeps no table, so it has no outlet. The alias is derived in the constructor, so the
    operator emits its assets even where outlets cannot be declared (native YAML Dags).

    `resource_group` maps each resource to its hints and adapters (BaseOperator's `resources` are the executor's);
    `None` selects every resource the source defines.

    `destination` is a dlt destination type and its factory's arguments under `name`, the destination name dlt
    reads its config and secrets under. `source_section` is the config section the source reads its config and
    secrets under, its own when unset. Secrets are dlt's to resolve, from any of its config providers.

    Inside a task loop, `refresh` applies to the first iteration only, and each load reports through an XCom
    whether its pipeline's last run left an initial snapshot for the next.
    """

    template_fields = ("refresh",)

    def __init__(
        self,
        *,
        source: str,
        resource_group: Mapping[str, Mapping[str, Any] | None] | None,
        destination: Mapping[str, Any],
        dataset_name: str,
        source_kwargs: Mapping[str, Any] | None = None,
        source_section: str | None = None,
        source_settings: Mapping[str, Any] | None = None,
        dlt_config: Mapping[str, Any] | None = None,
        refresh: str | None = None,
        **kwargs: Any,
    ) -> None:
        resource_group = None if resource_group is None else check_resource_group(resource_group)
        destination, source_settings, dlt_config = check_load_arguments(
            destination=destination, source_settings=source_settings, dlt_config=dlt_config
        )
        if "outlets" not in kwargs:
            kwargs["outlets"] = derive_outlets(destination=destination, dataset_name=dataset_name)
        super().__init__(**kwargs)
        self.source = source
        self.resource_group = resource_group
        self.destination = destination
        self.dataset_name = dataset_name
        self.source_kwargs = dict(source_kwargs or {})
        self.source_section = source_section
        self.source_settings = source_settings
        self.dlt_config = dlt_config
        self.refresh = refresh

    def call_source(self) -> Any:
        """The source called with its arguments, its resources selected."""
        source = call_source(source=self.source, source_section=self.source_section, source_kwargs=self.source_kwargs)
        if self.resource_group is None:
            return source.with_resources(*source.resources)
        return source.with_resources(*self.resource_group)

    def load(self, *, context: Any, group: Any, pipeline_name: str) -> dict[str, Any]:
        """Run one group of the called source under its pipeline, and emit an asset event per table it wrote."""
        import dlt
        from dlt.sources.helpers.replication.cdcx import is_initial_snapshot_pending

        refresh = parse_refresh_mode(self.refresh)
        loop = context.get("loop")
        # a refresh resets the pipelines once per DAG run, in any task loop: repeating it would restart the
        # snapshot every iteration
        if loop is not None and loop.index > 1:
            refresh = None
        self.log.info(
            "Loading resources %s with pipeline %s, refresh %s", list(group.selected_resources), pipeline_name, refresh
        )
        # a fresh working directory per run: state and schema are restored from the destination, never from
        # files a previous task left on the worker
        with (
            tempfile.TemporaryDirectory(prefix=f"{pipeline_name}-") as pipelines_dir,
            dlt.config.values({**RUN_CONFIG, **self.dlt_config}),
        ):
            pipeline = dlt.pipeline(
                pipeline_name=pipeline_name,
                pipelines_dir=pipelines_dir,
                destination=self.build_destination(),
                staging=self.build_staging(),
                dataset_name=self.dataset_name,
                progress=dlt.progress.log(log_period=PROGRESS_LOG_SECONDS, logger="stdout"),
            )
            source = self.prepare_group(group=group, pipeline_name=pipeline_name)
            # dlt annotates `refresh` as `TRefreshMode = None`, an implicit Optional
            load_info = pipeline.run(source, refresh=refresh)  # ty: ignore[invalid-argument-type]
            self.log.info("%s", load_info)
            tables = list_written_tables(pipeline)
            if loop is not None:
                context["ti"].xcom_push(key=SNAPSHOT_PENDING_KEY, value=is_initial_snapshot_pending(pipeline))
        self.emit_table_events(outlet_events=context["outlet_events"], tables=tables)
        return {"pipeline_name": pipeline_name, "loads_ids": list(load_info.loads_ids), "tables": tables}

    def prepare_group(self, *, group: Any, pipeline_name: str) -> Any:
        """The group with a schema named after its pipeline, the source's settings and each resource's hints."""
        from dlt.destinations import adapters

        source = group.clone(with_name=pipeline_name)
        for name, value in self.source_settings.items():
            setattr(source, name, value)
        for name in source.selected_resources:
            spec = self.resource_group.get(name, {}) if self.resource_group is not None else {}
            resource = source.resources[name]
            if hints := spec.get("hints"):
                # dlt takes the incremental as its arguments, `last_value_func` by name included
                resource.apply_hints(**hints)
            for adapter, arguments in spec.get("adapters", {}).items():
                getattr(adapters, f"{adapter}_adapter")(resource, **arguments)
        return source

    def emit_table_events(self, *, outlet_events: Any, tables: list[str]) -> None:
        """An asset event per table written, through each asset alias among the outlets."""
        location = locate_destination(self.destination)
        if location is None:
            return
        for outlet in self.outlets:
            if isinstance(outlet, AssetAlias):
                for table in tables:
                    outlet_events[outlet].add(Asset(location.table_uri(dataset=self.dataset_name, table=table)))

    def build_destination(self) -> Any:
        from dlt.common.destination import Destination

        return Destination.from_reference(
            self.destination["type"], destination_name=self.destination["name"], **self.destination["config"]
        )

    def build_staging(self) -> Any:
        from dlt.common.destination import Destination

        staging = self.destination["staging"]
        if staging is None:
            return None
        return Destination.from_reference(staging["type"], **staging["config"])


class DltSourceOperator(DltLoadOperator):
    """Load one group of a dlt source's resources under the pipeline `pipeline_name`."""

    ui_color = "#c6e2ff"

    def __init__(self, *, pipeline_name: str, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.pipeline_name = pipeline_name

    def execute(self, context: Any) -> dict[str, Any]:
        return self.load(context=context, group=self.call_source(), pipeline_name=self.pipeline_name)


class DltDecomposeOperator(DltLoadOperator):
    """
    Split a dlt source's resources into groups of linked resources, as dlt's Airflow helper does with
    `decompose("scc")`, load the first group, and return the others for DltSourceOperator to load in parallel.

    The first group loads before the others, creating the dataset and dlt's own tables once, as dlt's helper runs
    its first task before its parallel ones. Each other group is returned as the `pipeline_name` and
    `resource_group` of a DltSourceOperator. A group's pipeline is named `<pipeline_prefix>__<root>`, after the
    resource the group hangs off, so it keeps its state whether or not that resource is listed.

    The source is called here, when the DAG runs, with its secrets: building a DAG never calls it.
    """

    ui_color = "#a9cdf5"

    def __init__(self, *, pipeline_prefix: str, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.pipeline_prefix = pipeline_prefix

    def execute(self, context: Any) -> list[dict[str, Any]]:
        first, *rest = self.call_source().decompose("scc")
        groups = [
            {
                "pipeline_name": self.name_pipeline(group),
                "resource_group": {
                    name: (self.resource_group.get(name, {}) if self.resource_group is not None else {})
                    for name in group.selected_resources
                },
            }
            for group in rest
        ]
        for group in groups:
            self.log.info("Group %s loads next: %s", group["pipeline_name"], list(group["resource_group"]))
        self.load(context=context, group=first, pipeline_name=self.name_pipeline(first))
        return groups

    def name_pipeline(self, group: Any) -> str:
        return f"{self.pipeline_prefix}__{'__'.join(find_roots(group))}"


class DltLoopCheckOperator(BaseOperator):
    """
    The last task of a loop over a dlt DAG's loads: returns whether any load of the iteration left an initial
    snapshot for the next. It runs when the mapped loads are skipped because the source has one group.
    """

    ui_color = "#e8f1fb"

    def __init__(self, *, load_task_ids: list[str], **kwargs: Any) -> None:
        kwargs.setdefault("trigger_rule", TriggerRule.NONE_FAILED)
        super().__init__(**kwargs)
        self.load_task_ids = load_task_ids

    def execute(self, context: Any) -> bool:
        # a skipped mapped task pulls as None
        return any(context["ti"].xcom_pull(task_ids=self.load_task_ids, key=SNAPSHOT_PENDING_KEY))

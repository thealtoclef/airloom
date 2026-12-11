"""The dlt operator behind `kind: dlt`, also usable from native YAML Dags. All I/O happens in `execute()`."""

from __future__ import annotations

import os
import tempfile
from collections.abc import Mapping
from typing import Any, Literal, get_args

from airflow.sdk import Asset, BaseOperator, Connection
from pydantic import TypeAdapter

from airloom.spec import DestinationSpec, SecretRef, SourceSettings, StagingSpec, TableHints

# progress goes to stdout, which the Airflow 3 task supervisor captures into the task log
PROGRESS_LOG_SECONDS = 30
# the run settings of dlt's Airflow helper; staging tables are not truncated because every table of a source
# is its own task, and those tasks load in parallel
RUN_CONFIG = {
    "data_writer.buffer_max_items": 1000,
    "load.raise_on_failed_jobs": True,
    "destination.truncate_tables_on_staging_destination_before_load": False,
}


RefreshMode = Literal["drop_sources", "drop_resources", "drop_data"]
REFRESH_MODES: tuple[RefreshMode, ...] = get_args(RefreshMode)


def parse_refresh_mode(value: object) -> RefreshMode | None:
    if value is None:
        return None
    for mode in REFRESH_MODES:
        if value == mode:
            return mode
    raise ValueError(f"Refresh {value!r} is not one of {list(REFRESH_MODES)}")


SECRETS = TypeAdapter(dict[str, SecretRef])
# dlt takes the function itself; a spec names it
LAST_VALUE_FUNCS = {"max": max, "min": min}


def derive_asset_uri(*, destination: Mapping[str, Any], dataset: str, table: str) -> str:
    template = destination["asset_uri"]
    if "{database}" in template:
        raise ValueError(f"Destination asset_uri {template!r} has {{database}}, which only a dbt manifest provides")
    return template.format(dataset=dataset, table=table)


def check_adapters(adapters: Mapping[str, Any]) -> None:
    from dlt.destinations import adapters as dlt_adapters

    if unknown := sorted(name for name in adapters if not hasattr(dlt_adapters, f"{name}_adapter")):
        raise ValueError(f"dlt has no adapters {unknown}")


def build_incremental(arguments: Mapping[str, Any]) -> Any:
    import dlt

    options: dict[str, Any] = {name: value for name, value in arguments.items() if name != "last_value_func"}
    return dlt.sources.incremental(last_value_func=LAST_VALUE_FUNCS[arguments["last_value_func"]], **options)


def resolve_secret(ref: Mapping[str, Any]) -> Any:
    if "env" in ref:
        if ref["env"] not in os.environ:
            raise ValueError(f"Environment variable {ref['env']!r} is not set")
        return os.environ[ref["env"]]
    value = getattr(Connection.get(ref["connection"]), ref["field"])
    if value is None:
        raise ValueError(f"Connection {ref['connection']!r} has no {ref['field']}")
    return value


class DltResourceOperator(BaseOperator):
    """
    Load one table (a dlt resource) under its own pipeline, with a schema of the same name.

    dlt evaluates the resource's parents without loading them. With a schema named after the source, a fresh
    worker would restore the newest version written by any task of that source, including other tasks' tables.

    The outlet is derived in the constructor, so the operator emits its asset even where outlets cannot be
    declared (native YAML Dags).
    """

    ui_color = "#c6e2ff"
    template_fields = ("refresh",)

    def __init__(
        self,
        *,
        source: str,
        table: str,
        pipeline_name: str,
        destination: Mapping[str, Any],
        dataset_name: str,
        source_kwargs: Mapping[str, Any] | None = None,
        source_secrets: Mapping[str, Mapping[str, Any]] | None = None,
        staging: Mapping[str, Any] | None = None,
        asset_uri: str | None = None,
        hints: Mapping[str, Any] | None = None,
        adapters: Mapping[str, Mapping[str, Any]] | None = None,
        source_settings: Mapping[str, Any] | None = None,
        dlt_config: Mapping[str, Any] | None = None,
        refresh: str | None = None,
        **kwargs: Any,
    ) -> None:
        destination = DestinationSpec.model_validate(destination).model_dump()
        staging = StagingSpec.model_validate(staging).model_dump() if staging is not None else None
        source_secrets = {k: v.model_dump() for k, v in SECRETS.validate_python(source_secrets or {}).items()}
        source_kwargs = dict(source_kwargs or {})
        if both := sorted(set(source_kwargs) & set(source_secrets)):
            raise ValueError(f"Source arguments {both} are in both source_kwargs and source_secrets")
        hints = TableHints.model_validate(hints or {}).model_dump(exclude_none=True)
        adapters = {name: dict(arguments) for name, arguments in (adapters or {}).items()}
        check_adapters(adapters)
        source_settings = SourceSettings.model_validate(source_settings or {}).model_dump(exclude_none=True)
        dlt_config = dict(dlt_config or {})
        if reserved := sorted(set(dlt_config) & set(RUN_CONFIG)):
            raise ValueError(f"dlt_config keys {reserved} are set by the operator itself")
        if "outlets" not in kwargs:
            # a table_name hint renames the loaded table, and the asset follows it
            loaded_table = hints.get("table_name", table)
            uri = asset_uri or derive_asset_uri(destination=destination, dataset=dataset_name, table=loaded_table)
            kwargs["outlets"] = [Asset(uri)]
        super().__init__(**kwargs)
        self.source = source
        self.table = table
        self.pipeline_name = pipeline_name
        self.destination = destination
        self.staging = staging
        self.dataset_name = dataset_name
        self.source_kwargs = source_kwargs
        self.source_secrets = source_secrets
        self.hints = hints
        self.adapters = adapters
        self.source_settings = source_settings
        self.dlt_config = dlt_config
        self.refresh = refresh

    def execute(self, context: Any) -> dict[str, Any]:
        import dlt

        refresh = parse_refresh_mode(self.refresh)
        self.log.info("Loading table %s with pipeline %s, refresh %s", self.table, self.pipeline_name, refresh)
        # a fresh working directory per run: state and schema are restored from the destination, never from
        # files a previous task left on the worker
        with (
            tempfile.TemporaryDirectory(prefix=f"{self.pipeline_name}-") as pipelines_dir,
            dlt.config.values({**RUN_CONFIG, **self.dlt_config}),
        ):
            pipeline = dlt.pipeline(
                pipeline_name=self.pipeline_name,
                pipelines_dir=pipelines_dir,
                destination=self.build_destination(),
                staging=self.build_staging(),
                dataset_name=self.dataset_name,
                progress=dlt.progress.log(log_period=PROGRESS_LOG_SECONDS, logger="stdout"),
            )
            # dlt annotates `refresh` as `TRefreshMode = None`, an implicit Optional
            load_info = pipeline.run(self.build_source(), refresh=refresh)  # ty: ignore[invalid-argument-type]
        self.log.info("%s", load_info)
        return {"pipeline_name": self.pipeline_name, "loads_ids": list(load_info.loads_ids)}

    def build_source(self) -> Any:
        """Call the source with its arguments and secrets, select the table, then apply settings and hints."""
        from dlt.destinations import adapters

        from airloom.project import import_attribute

        secrets = {name: resolve_secret(ref) for name, ref in self.source_secrets.items()}
        source = import_attribute(self.source)(**self.source_kwargs, **secrets)
        source = source.with_resources(self.table).clone(with_name=self.pipeline_name)
        for name, value in self.source_settings.items():
            setattr(source, name, value)
        resource = source.resources[self.table]
        if self.hints:
            hints = dict(self.hints)
            if "incremental" in hints:
                hints["incremental"] = build_incremental(hints["incremental"])
            resource.apply_hints(**hints)
        for name, arguments in self.adapters.items():
            getattr(adapters, f"{name}_adapter")(resource, **arguments)
        return source

    def build_destination(self) -> Any:
        from dlt.common.destination import Destination

        return Destination.from_reference(self.destination["type"], **self.destination["config"])

    def build_staging(self) -> Any:
        from dlt.common.destination import Destination

        if self.staging is None:
            return None
        return Destination.from_reference(self.staging["type"], **self.staging["config"])

"""dlt operator shared by `kind: dlt` and `kind: reverse_etl`. All I/O happens in `execute()`."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from airflow.sdk import Asset, BaseOperator


def derive_asset_uri(*, destination: Mapping[str, Any], dataset: str, table: str) -> str:
    return f"{destination['type']}://{destination['project']}/{dataset}/{table}"


class DltResourceOperator(BaseOperator):
    """
    Run a subset of a dlt source's resources (tables) under one pipeline name.

    Outlets are derived in the constructor from the destination, dataset and tables, so the
    operator emits assets even where outlets cannot be declared (native YAML Dags).
    """

    ui_color = "#c6e2ff"

    def __init__(
        self,
        *,
        source: str,
        tables: Sequence[str],
        pipeline_name: str,
        destination: Mapping[str, Any],
        dataset_name: str,
        source_kwargs: Mapping[str, Any] | None = None,
        asset_uris: Mapping[str, str] | None = None,
        **kwargs: Any,
    ) -> None:
        if not tables:
            raise ValueError("Tables must not be empty")
        asset_uris = dict(asset_uris or {})
        if "outlets" not in kwargs:
            kwargs["outlets"] = [
                Asset(
                    asset_uris.get(table)
                    or derive_asset_uri(destination=destination, dataset=dataset_name, table=table)
                )
                for table in tables
            ]
        super().__init__(**kwargs)
        self.source = source
        self.tables = list(tables)
        self.pipeline_name = pipeline_name
        self.destination = dict(destination)
        self.dataset_name = dataset_name
        self.source_kwargs = dict(source_kwargs or {})

    def execute(self, context: Any) -> dict[str, Any]:
        import dlt

        from airloom.project import import_attribute

        source_factory = import_attribute(self.source)
        source = source_factory(**self.source_kwargs).with_resources(*self.tables)
        pipeline = dlt.pipeline(
            pipeline_name=self.pipeline_name,
            destination=self.build_destination(),
            dataset_name=self.dataset_name,
        )
        load_info = pipeline.run(source)
        self.log.info("%s", load_info)
        return {"pipeline_name": self.pipeline_name, "loads_ids": list(load_info.loads_ids)}

    def build_destination(self) -> Any:
        import dlt

        destination_type = self.destination["type"]
        if destination_type == "duckdb":
            return dlt.destinations.duckdb(credentials=self.destination["location"])
        raise ValueError(f"Unsupported destination type {destination_type!r}")

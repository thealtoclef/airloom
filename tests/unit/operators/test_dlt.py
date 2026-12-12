"""What DltResourceOperator hands to dlt, checked without a warehouse."""

from __future__ import annotations

import re
from types import SimpleNamespace
from typing import Any

import pytest

from airloom.operators.dlt import DltResourceOperator, resolve_secret

BIGQUERY = {
    "type": "bigquery",
    "config": {"project_id": "analytics", "location": "asia-southeast1"},
    "asset_uri": "bigquery://analytics/{dataset}/{table}",
}


def build_operator(**overrides: Any) -> DltResourceOperator:
    arguments: dict[str, Any] = {
        "task_id": "orders",
        "source": "airloom_demo.sources:demo_source",
        "table": "orders",
        "pipeline_name": "demo__orders",
        "destination": BIGQUERY,
        "dataset_name": "shop",
        **overrides,
    }
    return DltResourceOperator(**arguments)


def test_bigquery_destination_and_filesystem_staging() -> None:
    staging = {"type": "filesystem", "config": {"bucket_url": "gs://lake/dlt"}}
    operator = build_operator(destination={**BIGQUERY, "staging": staging})

    destination = operator.build_destination()
    staging = operator.build_staging()

    assert (destination.destination_name, destination.config_params) == (
        "bigquery",
        {"project_id": "analytics", "location": "asia-southeast1"},
    )
    assert (staging.destination_name, staging.config_params) == ("filesystem", {"bucket_url": "gs://lake/dlt"})
    assert [o.uri for o in operator.outlets] == ["bigquery://analytics/shop/orders"]


def test_no_staging_unless_declared() -> None:
    assert build_operator().build_staging() is None


def test_any_dlt_destination_by_name_with_its_declared_uri() -> None:
    operator = build_operator(
        destination={
            "type": "postgres",
            "config": {"credentials": "postgresql://loader@db:5432/lake"},
            "asset_uri": "postgres://db:5432/lake/{dataset}/{table}",
        }
    )
    destination = operator.build_destination()
    assert (destination.destination_name, destination.config_params) == (
        "postgres",
        {"credentials": "postgresql://loader@db:5432/lake"},
    )
    assert [o.uri for o in operator.outlets] == ["postgres://db:5432/lake/shop/orders"]


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"destination": {"type": "bigquery", "config": {}}}, "asset_uri"),
        (
            {"destination": {**BIGQUERY, "asset_uri": "bigquery://analytics/{table}"}},
            "Template must contain the fields {dataset} and {table}",
        ),
        ({"destination": {**BIGQUERY, "project_id": "x"}}, "Extra inputs are not permitted"),
        (
            {"destination": {**BIGQUERY, "asset_uri": "bigquery://{database}/{dataset}/{table}"}},
            "has {database}, which only a dbt manifest provides",
        ),
        ({"destination": {**BIGQUERY, "staging": {"config": {}}}}, "staging.type"),
        ({"source_secrets": {"token": {"env": "A", "connection": "b"}}}, "Extra inputs are not permitted"),
        (
            {"source_kwargs": {"token": "x"}, "source_secrets": {"token": {"env": "TOKEN"}}},
            "Source arguments ['token'] are in both source_kwargs and source_secrets",
        ),
        ({"dlt_config": {"load.raise_on_failed_jobs": False}}, "set by the operator itself"),
        ({"hints": {"primary_key": ["id"], "unknown": 1}}, "Extra inputs are not permitted"),
        ({"source_settings": {"max_table_nesting": -1}}, "greater than or equal to 0"),
        ({"adapters": {"nope": {}}}, "dlt has no adapters ['nope']"),
        ({"hints": {"incremental": {"lag": 60}}}, "cursor_path"),
        ({"hints": {"incremental": {"cursor_path": "id", "last_value_func": "median"}}}, "last_value_func"),
    ],
)
def test_invalid_arguments_fail_on_construction(overrides: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=re.escape(message)):
        build_operator(**overrides)


def test_env_secret_is_read_at_execution(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SHOP_TOKEN", "s3cret")
    assert resolve_secret({"env": "SHOP_TOKEN"}) == "s3cret"


def test_missing_env_secret_fails_naming_it(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SHOP_TOKEN", raising=False)
    with pytest.raises(ValueError, match="Environment variable 'SHOP_TOKEN' is not set"):
        resolve_secret({"env": "SHOP_TOKEN"})


def test_connection_secret_reads_one_field(monkeypatch: pytest.MonkeyPatch) -> None:
    from airflow.sdk import Connection

    monkeypatch.setattr(Connection, "get", lambda conn_id: SimpleNamespace(password=f"{conn_id}-pw", login=None))

    assert resolve_secret({"connection": "shop_api", "field": "password"}) == "shop_api-pw"
    with pytest.raises(ValueError, match="Connection 'shop_api' has no login"):
        resolve_secret({"connection": "shop_api", "field": "login"})


def test_source_gets_its_settings_and_the_tables_hints(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AIRLOOM_DEMO_TOKEN", "token")
    operator = build_operator(
        source_secrets={"api_token": {"env": "AIRLOOM_DEMO_TOKEN"}},
        source_settings={"max_table_nesting": 0},
        hints={"table_name": "shop_orders", "primary_key": ["id"], "write_disposition": "merge"},
        adapters={"bigquery": {"partition": "created_at", "cluster": ["user_id"], "table_description": "Orders"}},
    )

    source = operator.build_source()
    table = source.resources["orders"].compute_table_schema()

    assert (source.name, source.max_table_nesting, list(source.selected_resources)) == ("demo__orders", 0, ["orders"])
    assert (table["name"], table["write_disposition"]) == ("shop_orders", "merge")
    assert table["columns"]["id"]["primary_key"] is True
    assert table["columns"]["created_at"]["x-bigquery-partition"] is True
    assert table["x-bigquery-cluster-columns"] == ["user_id"]
    assert table["x-bigquery-table-description"] == "Orders"
    assert [o.uri for o in operator.outlets] == ["bigquery://analytics/shop/shop_orders"]


def test_incremental_hint_reaches_dlt_as_its_arguments() -> None:
    operator = build_operator(
        source_kwargs={"api_token": "token"},
        hints={"incremental": {"cursor_path": "updated_at", "last_value_func": "min", "lag": 3600}},
    )

    incremental = operator.build_source().resources["orders"].incremental

    assert (incremental.cursor_path, incremental.last_value_func, incremental.lag) == ("updated_at", min, 3600)
    # unset arguments keep dlt's own defaults
    assert (incremental.range_start, incremental.range_end, incremental.on_cursor_value_missing) == (
        "closed",
        "open",
        "raise",
    )

"""What DltResourceOperator hands to dlt, checked without a destination to load into."""

from __future__ import annotations

import re
from typing import Any

import pytest
from dlt.common.configuration.exceptions import ConfigFieldMissingException

from airloom.operators.dlt import DltResourceOperator

BIGQUERY = {"name": "lake", "type": "bigquery", "config": {"project_id": "analytics", "location": "asia-southeast1"}}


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

    # the alias is dlt's destination name, the config section the destination's secrets are read from
    assert (destination.destination_name, destination.config_params) == (
        "lake",
        {"project_id": "analytics", "location": "asia-southeast1", "destination_name": "lake"},
    )
    assert (staging.destination_name, staging.config_params) == ("filesystem", {"bucket_url": "gs://lake/dlt"})
    assert [o.uri for o in operator.outlets] == ["bigquery://analytics/shop/orders"]


def test_no_staging_unless_declared() -> None:
    assert build_operator().build_staging() is None


def test_the_outlet_is_named_by_where_the_destination_keeps_the_table() -> None:
    operator = build_operator(
        destination={"name": "lake", "type": "postgres", "config": {"credentials": "postgresql://loader@db/lake"}}
    )

    assert [o.uri for o in operator.outlets] == ["postgres://db:5432/lake/shop/orders"]


def test_a_sink_keeps_no_table_so_its_task_has_no_outlet() -> None:
    sink = {"name": "crm_api", "type": "destination", "config": {"destination_callable": "crm.push"}}

    assert build_operator(destination=sink).outlets == []


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"destination": {"type": "bigquery", "config": {"project_id": "x"}}}, "name"),
        ({"destination": {**BIGQUERY, "project_id": "x"}}, "Extra inputs are not permitted"),
        ({"destination": {**BIGQUERY, "config": {}}}, "Destination type 'bigquery' needs its project_id"),
        ({"destination": {**BIGQUERY, "staging": {"config": {}}}}, "staging.type"),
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


def test_the_source_reads_its_secrets_in_its_section(monkeypatch: pytest.MonkeyPatch) -> None:
    # dlt resolves the secret from its own providers, here the environment, under the section it is given
    monkeypatch.setenv("SOURCES__SHOP_A__API_TOKEN", "token-a")
    monkeypatch.delenv("SOURCES__API_TOKEN", raising=False)

    source = build_operator(source_section="shop_a").build_source()

    assert source.section == "shop_a"
    with pytest.raises(ConfigFieldMissingException, match="api_token"):
        build_operator(source_section="shop_b").build_source()


def test_source_gets_its_settings_and_the_tables_hints(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SOURCES__DEMO__API_TOKEN", "token")
    operator = build_operator(
        source_section="demo",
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

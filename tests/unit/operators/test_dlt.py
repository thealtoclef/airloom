"""
How DltDecomposeOperator splits a source into groups, what DltSourceOperator hands to dlt, the assets it emits,
and how a load inside a loop reports an initial snapshot left for the next iteration.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import duckdb
import pytest
from airflow.sdk import AssetAlias
from airflow.sdk.exceptions import AirflowFailException
from airflow.sdk.execution_time.context import OutletEventAccessors
from dlt.common.configuration.exceptions import ConfigFieldMissingException

from airloom.operators.dlt import DltDecomposeOperator, DltLoopCheckOperator, DltSourceOperator, is_snapshot_complete

BIGQUERY = {"name": "lake", "type": "bigquery", "config": {"project_id": "analytics", "location": "asia-southeast1"}}


def build_operator(**overrides: Any) -> DltSourceOperator:
    arguments: dict[str, Any] = {
        "task_id": "orders",
        "source": "airloom_demo.sources:demo_source",
        "resource_group": {"orders": {}},
        "pipeline_name": "demo__orders",
        "destination": BIGQUERY,
        "dataset_name": "shop",
        **overrides,
    }
    return DltSourceOperator(**arguments)


def prepare(operator: DltSourceOperator) -> Any:
    """The source the operator runs: called, its group selected, its settings and hints applied."""
    return operator.prepare_group(group=operator.call_source(), pipeline_name=operator.pipeline_name)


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
    assert operator.outlets == [AssetAlias("bigquery://analytics/shop")]


def test_no_staging_unless_declared() -> None:
    assert build_operator().build_staging() is None


def test_the_outlet_is_an_alias_named_by_where_the_destination_keeps_the_dataset() -> None:
    operator = build_operator(
        destination={"name": "lake", "type": "postgres", "config": {"credentials": "postgresql://loader@db/lake"}}
    )

    assert operator.outlets == [AssetAlias("postgres://db:5432/lake/shop")]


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
        ({"resource_group": {"orders": {"hints": {"primary_key": ["id"], "unknown": 1}}}}, "Extra inputs"),
        ({"source_settings": {"max_table_nesting": -1}}, "greater than or equal to 0"),
        ({"resource_group": {"orders": {"adapters": {"nope": {}}}}}, "dlt has no adapters ['nope']"),
        ({"resource_group": {"orders": {"hints": {"incremental": {"lag": 60}}}}}, "cursor_path"),
        (
            {"resource_group": {"orders": {"hints": {"incremental": {"cursor_path": "id", "last_value_func": "x"}}}}},
            "last_value_func",
        ),
        ({"resource_group": {}}, "A dlt task loads one or more resources"),
    ],
)
def test_invalid_arguments_fail_on_construction(overrides: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=re.escape(message)):
        build_operator(**overrides)


def test_the_source_reads_its_secrets_in_its_section(monkeypatch: pytest.MonkeyPatch) -> None:
    # dlt resolves the secret from its own providers, here the environment, under the section it is given
    monkeypatch.setenv("SOURCES__SHOP_A__API_TOKEN", "token-a")
    monkeypatch.delenv("SOURCES__API_TOKEN", raising=False)

    source = prepare(build_operator(source_section="shop_a"))

    assert source.section == "shop_a"
    with pytest.raises(ConfigFieldMissingException, match="api_token"):
        prepare(build_operator(source_section="shop_b"))


def test_source_gets_its_settings_and_each_resources_hints(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SOURCES__DEMO__API_TOKEN", "token")
    operator = build_operator(
        source_section="demo",
        source_settings={"max_table_nesting": 0},
        resource_group={
            "orders": {
                "hints": {"table_name": "shop_orders", "primary_key": ["id"], "write_disposition": "merge"},
                "adapters": {
                    "bigquery": {"partition": "created_at", "cluster": ["user_id"], "table_description": "Orders"}
                },
            }
        },
    )

    source = prepare(operator)
    table = source.resources["orders"].compute_table_schema()

    assert (source.name, source.max_table_nesting, list(source.selected_resources)) == ("demo__orders", 0, ["orders"])
    assert (table["name"], table["write_disposition"]) == ("shop_orders", "merge")
    assert table["columns"]["id"]["primary_key"] is True
    assert table["columns"]["created_at"]["x-bigquery-partition"] is True
    assert table["x-bigquery-cluster-columns"] == ["user_id"]
    assert table["x-bigquery-table-description"] == "Orders"


def test_omitting_a_resource_group_selects_all_source_resources() -> None:
    source = prepare(build_operator(resource_group=None, source_kwargs={"api_token": "token"}))

    assert set(source.selected_resources) == {"users", "user_details", "orders"}


def test_omitting_a_resource_group_selects_resources_deselected_by_the_source() -> None:
    source = prepare(
        build_operator(
            source="tests.unit.operators.selection_source:selection_source",
            resource_group=None,
        )
    )

    assert set(source.selected_resources) == {"hidden", "visible"}


def test_incremental_hint_reaches_dlt_as_its_arguments() -> None:
    operator = build_operator(
        source_kwargs={"api_token": "token"},
        resource_group={
            "orders": {"hints": {"incremental": {"cursor_path": "updated_at", "last_value_func": "min", "lag": 3600}}}
        },
    )

    incremental = prepare(operator).resources["orders"].incremental

    assert (incremental.cursor_path, incremental.last_value_func, incremental.lag) == ("updated_at", min, 3600)
    # unset arguments keep dlt's own defaults
    assert (incremental.range_start, incremental.range_end, incremental.on_cursor_value_missing) == (
        "closed",
        "open",
        "raise",
    )


def build_decompose(*, tmp_path: Path, **overrides: Any) -> DltDecomposeOperator:
    arguments: dict[str, Any] = {
        "task_id": "load_first",
        "source": "airloom_demo.sources:demo_source",
        "source_kwargs": {"api_token": "token"},
        "resource_group": {"users": {}, "user_details": {}, "orders": {"hints": {"primary_key": ["id"]}}},
        "pipeline_prefix": "demo",
        "destination": duckdb_destination(tmp_path),
        "dataset_name": "demo",
        **overrides,
    }
    return DltDecomposeOperator(**arguments)


def duckdb_destination(tmp_path: Path) -> dict[str, Any]:
    return {"name": "warehouse", "type": "duckdb", "config": {"credentials": str(tmp_path / "w.duckdb")}}


def test_the_first_task_loads_the_first_group_and_hands_on_the_others(tmp_path: Path) -> None:
    outlet_events = OutletEventAccessors()

    groups = build_decompose(tmp_path=tmp_path).execute(context={"outlet_events": outlet_events})

    # dlt's decomposition: a parent with the transformer it feeds, extracted once, then the unlinked resource
    assert groups == [
        {"pipeline_name": "demo__orders", "resource_group": {"orders": {"hints": {"primary_key": ["id"]}}}}
    ]
    [alias] = build_decompose(tmp_path=tmp_path).outlets
    assert [e.dest_asset_key.uri for e in outlet_events[alias].asset_alias_events] == [
        "duckdb://w/demo/user_details",
        "duckdb://w/demo/users",
    ]


def test_a_group_is_named_after_its_root_whether_or_not_it_is_listed(tmp_path: Path) -> None:
    operator = build_decompose(tmp_path=tmp_path, resource_group={"user_details": {}, "orders": {}})

    groups = operator.execute(context={"outlet_events": OutletEventAccessors()})

    # dlt extracts the parent without loading it, and the first group's pipeline is named after it
    assert groups == [{"pipeline_name": "demo__orders", "resource_group": {"orders": {}}}]
    with duckdb.connect(str(tmp_path / "w.duckdb"), read_only=True) as warehouse:
        schemas = warehouse.execute("select distinct schema_name from demo._dlt_version").fetchall()
    assert schemas == [("demo__users",)]


def test_a_source_of_one_group_hands_on_none(tmp_path: Path) -> None:
    operator = build_decompose(tmp_path=tmp_path, resource_group={"orders": {}})

    assert operator.execute(context={"outlet_events": OutletEventAccessors()}) == []


def test_decomposing_without_a_resource_group_selects_all_resources(tmp_path: Path) -> None:
    operator = build_decompose(tmp_path=tmp_path, resource_group=None)

    groups = operator.execute(context={"outlet_events": OutletEventAccessors()})

    assert groups == [{"pipeline_name": "demo__orders", "resource_group": {"orders": {}}}]


def test_each_table_a_run_writes_is_an_asset_event_through_the_alias(tmp_path: Path) -> None:
    operator = DltSourceOperator(
        task_id="changes",
        source="tests.unit.operators.routed_source:routed_source",
        resource_group={"changes": {}},
        pipeline_name="routed__changes",
        destination=duckdb_destination(tmp_path),
        dataset_name="shop",
    )
    outlet_events = OutletEventAccessors()

    result = operator.execute(context={"outlet_events": outlet_events})

    # one resource routes its rows to two tables, which no spec could list
    assert result["tables"] == ["customers", "orders"]
    [alias] = operator.outlets
    assert [e.dest_asset_key.uri for e in outlet_events[alias].asset_alias_events] == [
        "duckdb://w/shop/customers",
        "duckdb://w/shop/orders",
    ]


class FakeLoop:
    def __init__(self, *, index: int, result: Any = None, max_iterations: int = 10) -> None:
        self.index = index
        self.result = result
        self.max_iterations = max_iterations


class FakeTaskInstance:
    def __init__(self, pulled: list[Any] | None = None) -> None:
        self.pushed: dict[str, Any] = {}
        self.pulled = pulled or []

    def xcom_push(self, *, key: str, value: Any) -> None:
        self.pushed[key] = value

    def xcom_pull(self, *, task_ids: list[str], key: str) -> list[Any]:
        return self.pulled


@pytest.mark.parametrize("pending", [True, False], ids=["pending", "complete"])
def test_a_load_in_a_loop_reports_whether_a_snapshot_is_pending(tmp_path: Path, pending: bool) -> None:
    operator = DltSourceOperator(
        task_id="cdc",
        source="tests.unit.operators.snapshot_source:snapshot_source",
        source_kwargs={"pending": pending},
        resource_group={"cdc": {}},
        pipeline_name="snapshot__cdc",
        destination=duckdb_destination(tmp_path),
        dataset_name="replica",
    )
    ti = FakeTaskInstance()

    operator.execute(context={"outlet_events": OutletEventAccessors(), "loop": FakeLoop(index=1), "ti": ti})

    assert ti.pushed == {"snapshot_pending": pending}


def test_a_load_outside_a_loop_reports_nothing(tmp_path: Path) -> None:
    operator = DltSourceOperator(
        task_id="cdc",
        source="tests.unit.operators.snapshot_source:snapshot_source",
        resource_group={"cdc": {}},
        pipeline_name="snapshot__cdc",
        destination=duckdb_destination(tmp_path),
        dataset_name="replica",
    )
    ti = FakeTaskInstance()

    operator.execute(context={"outlet_events": OutletEventAccessors(), "ti": ti})

    assert ti.pushed == {}


@pytest.mark.parametrize(("index", "expected"), [(1, "drop_sources"), (2, "None")], ids=["first", "later"])
def test_refresh_applies_to_the_first_iteration_only(
    tmp_path: Path, capfd: pytest.CaptureFixture[str], index: int, expected: str
) -> None:
    operator = DltSourceOperator(
        task_id="cdc",
        source="tests.unit.operators.snapshot_source:snapshot_source",
        resource_group={"cdc": {}},
        pipeline_name="snapshot__cdc",
        destination=duckdb_destination(tmp_path),
        dataset_name="replica",
        refresh="drop_sources",
    )

    operator.execute(
        context={"outlet_events": OutletEventAccessors(), "loop": FakeLoop(index=index), "ti": FakeTaskInstance()}
    )

    output = capfd.readouterr()
    assert f"with pipeline snapshot__cdc, refresh {expected}" in output.out + output.err


@pytest.mark.parametrize(
    ("pulled", "expected"), [([False, None], False), ([False, True], True), ([], False)], ids=["none", "one", "empty"]
)
def test_the_loop_check_returns_whether_any_load_left_a_snapshot(pulled: list[Any], expected: bool) -> None:
    check = DltLoopCheckOperator(task_id="check_snapshot", load_task_ids=["load_first", "load"])

    assert check.execute(context={"ti": FakeTaskInstance(pulled)}) is expected


@pytest.mark.parametrize(("result", "stop"), [(True, False), (False, True)], ids=["pending", "complete"])
def test_the_loop_stops_once_no_snapshot_is_pending(result: bool, stop: bool) -> None:
    assert is_snapshot_complete(loop=FakeLoop(index=1, result=result)).stop is stop


def test_the_last_iteration_stops_with_the_snapshot_pending() -> None:
    decision = is_snapshot_complete(loop=FakeLoop(index=3, result=True, max_iterations=3))

    assert decision.stop is True
    assert decision.reason == "An initial snapshot continues in the next DAG run"


def test_a_missing_snapshot_check_fails_the_loop() -> None:
    with pytest.raises(AirflowFailException, match="The snapshot check returned no result for this iteration"):
        is_snapshot_complete(loop=FakeLoop(index=1, result=None))


def test_the_loop_check_takes_a_trigger_rule() -> None:
    check = DltLoopCheckOperator(task_id="check_snapshot", load_task_ids=["load_first"], trigger_rule="all_done")

    assert check.trigger_rule == "all_done"

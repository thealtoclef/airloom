"""
`kind: dlt` builds a first task that splits the source into dlt's groups of linked resources when the DAG runs and
loads the first, then a task mapped over the others, each group under its own pipeline, emitting its tables' assets.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
from airflow.dag_processing.dagbag import DagBag
from airflow.sdk import AssetAlias, TriggerRule

from tests._helpers import copy_bundle, load_dagbag, rewrite


def load_argument(dag: Any, name: str) -> tuple[Any, Any]:
    """An argument of the first task and of the mapped task over the other groups, which must agree."""
    return getattr(dag.get_task("load_first"), name), dag.get_task("load").partial_kwargs[name]


def test_dlt_spec_builds_a_first_group_task_and_a_task_mapped_over_the_others(dagbag: DagBag) -> None:
    dag = dagbag.dags["dlt__demo"]
    first, rest = dag.get_task("load_first"), dag.get_task("load")
    assert rest.upstream_task_ids == {"load_first"}
    # the groups are dlt's, found when the source is called: the spec lists resources only
    assert first.resource_group == {
        "users": {},
        "user_details": {},
        "orders": {"hints": {"primary_key": ["id"], "write_disposition": "merge"}},
    }
    assert first.pipeline_prefix == "demo"
    assert rest.partial_kwargs["map_index_template"] == "{{ task.pipeline_name }}"
    assert load_argument(dag, "outlets") == ([AssetAlias("duckdb://warehouse/demo")],) * 2


def test_dlt_dag_has_a_refresh_param_rendered_natively(dagbag: DagBag) -> None:
    dag = dagbag.dags["dlt__demo"]
    assert dag.params["refresh"] is None
    assert dag.params.get_param("refresh").schema["enum"] == [None, "drop_sources", "drop_resources", "drop_data"]
    assert dag.render_template_as_native_obj is True
    assert load_argument(dag, "refresh") == ("{{ params.refresh }}",) * 2


def test_a_source_reads_its_secrets_under_its_connections_name(dagbag: DagBag) -> None:
    # dlt resolves them itself, as SOURCES__DEMO__<ARGUMENT>
    assert load_argument(dagbag.dags["dlt__demo"], "source_section") == ("demo", "demo")


def test_dlt_config_combines_the_spec_and_its_defaults_set(dagbag: DagBag) -> None:
    config = {"normalize.loader_file_format": "jsonl", "runtime.dlthub_telemetry": False}
    assert load_argument(dagbag.dags["dlt__demo"], "dlt_config") == (config, config)


def test_spec_dlt_config_overrides_the_defaults_set(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="normalize.loader_file_format: jsonl\n",
        new="normalize.loader_file_format: jsonl\n  runtime.dlthub_telemetry: true\n",
    )

    config = {"normalize.loader_file_format": "jsonl", "runtime.dlthub_telemetry": True}
    assert load_argument(load_dagbag(bundle).dags["dlt__demo"], "dlt_config") == (config, config)


@pytest.mark.parametrize(
    ("default_args", "expected"),
    [
        ("do_xcom_push: false", "default_args 'do_xcom_push' cannot be false for kind: dlt"),
        ("multiple_outputs: true", "default_args 'multiple_outputs' cannot be true for kind: dlt"),
        (
            "render_template_as_native_obj: false",
            "default_args 'render_template_as_native_obj' cannot be false for kind: dlt",
        ),
    ],
)
def test_dlt_spec_rejects_default_args_that_break_its_tasks(tmp_path: Path, default_args: str, expected: str) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new=f"source: demo\ndefault_args:\n  {default_args}\n",
    )

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]
    assert re.search(rf"dlt__demo\.airloom\.yaml:12:\d+: {re.escape(expected)}", error)


def test_dlt_spec_override_can_repair_a_defaults_set(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "airloom.yaml",
        old="      retries: 2\n",
        new="      do_xcom_push: false\n      retries: 2\n",
    )

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]
    assert "airloom.yaml:7:" in error
    assert "default_args 'do_xcom_push' cannot be false for kind: dlt" in error

    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new="source: demo\ndefault_args:\n  do_xcom_push: true\n",
    )

    task = load_dagbag(bundle).dags["dlt__demo"].get_task("load_first")
    assert task.do_xcom_push is True


@pytest.mark.parametrize(("value", "mode"), [(None, None), ("drop_data", "drop_data")])
def test_refresh_mode_is_parsed(value, mode) -> None:
    from airloom.operators.dlt import parse_refresh_mode

    assert parse_refresh_mode(value) == mode


def test_unknown_refresh_mode_fails() -> None:
    from airloom.operators.dlt import parse_refresh_mode

    with pytest.raises(ValueError, match="Refresh 'None' is not one of"):
        parse_refresh_mode("None")


def test_a_spec_can_declare_its_own_source_connection(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new="""\
source: demo_local
connections:
  demo_local:
    type: airloom_demo.sources:demo_source
""",
    )

    dag = load_dagbag(bundle).dags["dlt__demo"]

    assert load_argument(dag, "source") == ("airloom_demo.sources:demo_source",) * 2
    assert load_argument(dag, "source_section") == ("demo_local",) * 2
    assert dag.get_task("load_first").pipeline_prefix == "dlt__demo"


def test_local_sources_with_the_same_name_are_namespaced_by_dag(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    spec = bundle / "dags/demo/dlt__demo.airloom.yaml"
    rewrite(
        spec,
        old="source: demo\n",
        new="""\
source: shop
connections:
  shop:
    type: airloom_demo.sources:demo_source
""",
    )
    other = bundle / "dags/demo/dlt__other.airloom.yaml"
    other.write_text(spec.read_text().replace("dag_id: dlt__demo", "dag_id: dlt__other"))

    dags = load_dagbag(bundle).dags
    assert dags["dlt__demo"].get_task("load_first").pipeline_prefix == "dlt__demo"
    assert dags["dlt__other"].get_task("load_first").pipeline_prefix == "dlt__other"


@pytest.mark.parametrize(
    ("connection_type", "expected"),
    [
        ("nope.module:src", "Cannot import source 'nope.module:src'"),
        ("airloom_demo.alerts:on_failure", "Source 'airloom_demo.alerts:on_failure' is not a @dlt.source"),
    ],
)
def test_an_invalid_local_source_is_an_error_at_its_connection_type(
    tmp_path: Path, connection_type: str, expected: str
) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new=f"source: local\nconnections:\n  local:\n    type: {connection_type}\n",
    )

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]
    assert re.search(rf"dlt__demo\.airloom\.yaml:13:\d+: {re.escape(expected)}", error)


def test_a_spec_cannot_declare_a_connection_that_shadows_the_project_file(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new="""\
source: demo
connections:
  demo:
    type: airloom_demo.sources:demo_source
""",
    )

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]
    assert "Connection 'demo' is declared in both the spec and the project file" in error


def test_a_spec_can_declare_its_own_destination_connection(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="destination: warehouse\n",
        new="""\
destination: warehouse_local
connections:
  warehouse_local:
    type: duckdb
    config: {credentials: /tmp/airloom/local.duckdb}
""",
    )

    dag = load_dagbag(bundle).dags["dlt__demo"]

    assert load_argument(dag, "outlets") == ([AssetAlias("duckdb://local/demo")],) * 2


def test_explicit_null_resources_is_an_error(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="""\
resources:
  users: {}
  user_details: {}
  orders:
    hints: {primary_key: [id], write_disposition: merge}
""",
        new="resources: null\n",
    )

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]
    assert re.search(
        r"dlt__demo\.airloom\.yaml:15:\d+: resources: Value error, Resources must be a mapping when set",
        error,
    )


def test_omitting_resources_selects_every_resource_of_a_dlt_source(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="""\
resources:
  users: {}
  user_details: {}
  orders:
    hints: {primary_key: [id], write_disposition: merge}
""",
        new="",
    )

    dag = load_dagbag(bundle).dags["dlt__demo"]

    assert dag.get_task("load_first").resource_group is None


def test_unimportable_source_is_an_import_error_on_the_spec(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    project_file = bundle / "airloom.yaml"
    project_file.write_text(project_file.read_text().replace("airloom_demo.sources:demo_source", "nope.module:src"))

    bag = load_dagbag(bundle)

    assert "Cannot import source 'nope.module:src'" in bag.import_errors["dags/demo/dlt__demo.airloom.yaml"]


def test_a_resource_is_named_as_its_source_names_it(tmp_path: Path) -> None:
    # a source may name a resource after a number, such as a binlog reader's server id
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / "dags/demo/dlt__demo.airloom.yaml", old="  users: {}", new='  "1234": {}')

    first = load_dagbag(bundle).dags["dlt__demo"].get_task("load_first")

    assert "1234" in first.resource_group


def test_a_resource_name_that_cannot_name_a_pipeline_is_an_import_error(tmp_path: Path) -> None:
    # a group's pipeline is named after its resource, so dlt's rule for a pipeline name applies
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / "dags/demo/dlt__demo.airloom.yaml", old="  users: {}", new="  us.ers: {}")

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]

    assert "16:11: Resource 'us.ers' cannot name a dlt pipeline" in error


RELATIONS_SPEC = "dags/demo/reverse_etl__demo.airloom.yaml"


def test_a_source_connection_gives_its_config_as_arguments(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "airloom.yaml",
        old="    type: airloom_demo.sources:demo_source\n",
        new="    type: airloom_demo.sources:demo_source\n    config: {base_url: https://api.example}\n",
    )

    dag = load_dagbag(bundle).dags["dlt__demo"]

    assert load_argument(dag, "source") == ("airloom_demo.sources:demo_source",) * 2
    assert load_argument(dag, "source_kwargs") == ({"base_url": "https://api.example"},) * 2


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        (
            "    type: airloom_demo.sources:demo_source\n",
            "    type: airloom_demo.sources:demo_source\n    config: {api_token: x}\n",
            "11:28: source_kwargs keys ['api_token'] are set in both the spec and connection 'demo'",
        ),
        (
            "    type: airloom_demo.sources:demo_source\n",
            "    type: airloom_demo.alerts:on_failure\n",
            "10:9: Source 'airloom_demo.alerts:on_failure' is not a @dlt.source",
        ),
    ],
)
def test_a_source_connection_is_a_dlt_source_whose_config_the_spec_adds_to(
    tmp_path: Path, old: str, new: str, expected: str
) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / "airloom.yaml", old=old, new=new)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="source: demo\n",
        new="source: demo\nsource_kwargs: {api_token: y}\n",
    )

    assert expected in load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        ("  users: {}", "  users: {columns: [id]}", "16:20: Columns are read from a connection's relations only"),
        ("destination: warehouse", "destination: demo", "13:14: Connection 'demo' is a dlt source"),
        ("source: demo", "source: lake", "10:9: Connection 'lake' is not declared in the project file"),
    ],
)
def test_an_invalid_source_is_an_import_error_on_the_spec(tmp_path: Path, old: str, new: str, expected: str) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / "dags/demo/dlt__demo.airloom.yaml", old=old, new=new)

    assert expected in load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]


def test_a_connections_dbt_models_are_read_by_name(dagbag: DagBag) -> None:
    dag = dagbag.dags["reverse_etl__demo"]
    first = dag.get_task("load_first")
    assert first.source == "airloom.sources.relation:relation_source"
    assert first.pipeline_prefix == "warehouse"
    assert first.source_kwargs == {
        "destination": {
            "name": "warehouse",
            "type": "duckdb",
            "config": {"credentials": "/tmp/airloom/warehouse.duckdb"},
        },
        # a resource per model, named by the model, reading its relation
        "relations": [
            {
                "name": "user_orders",
                "database": "warehouse",
                "schema": "marts",
                "table": "customer_orders",
                "columns": ["user_id", "name", "orders"],
            },
            {"name": "stg_orders", "database": "warehouse", "schema": "marts", "table": "stg_orders", "columns": None},
        ],
        "chunk_size": 1000,
    }


def test_the_tasks_read_the_relations_assets_and_emit_their_tables(dagbag: DagBag) -> None:
    dag = dagbag.dags["reverse_etl__demo"]
    inlets = [
        "duckdb://warehouse/marts/customer_orders",
        "duckdb://warehouse/marts/stg_orders",
    ]
    assert [[i.uri for i in task_inlets] for task_inlets in load_argument(dag, "inlets")] == [inlets, inlets]
    assert load_argument(dag, "outlets") == ([AssetAlias("duckdb://apps/crm")],) * 2


def test_reading_relations_is_a_dlt_load_like_any_other(dagbag: DagBag) -> None:
    dag = dagbag.dags["reverse_etl__demo"]
    assert dag.params["refresh"] is None
    assert load_argument(dag, "refresh") == ("{{ params.refresh }}",) * 2
    assert load_argument(dag, "dataset_name") == ("crm", "crm")
    assert load_argument(dag, "dlt_config") == ({"runtime.dlthub_telemetry": False},) * 2
    # unset incremental arguments are left out, so dlt applies its own defaults
    assert dag.get_task("load_first").resource_group["stg_orders"] == {
        "hints": {"incremental": {"cursor_path": "order_id", "row_order": "asc"}}
    }


def test_a_datasets_tables_are_read_by_name(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / RELATIONS_SPEC, old="  manifest: dbt/manifests/demo.json", new="  dataset: marts")
    rewrite(bundle / RELATIONS_SPEC, old="  user_orders:\n", new="  customer_orders:\n")

    first = load_dagbag(bundle).dags["reverse_etl__demo"].get_task("load_first")

    assert first.source_kwargs["relations"][0] == {
        "name": "customer_orders",
        "database": None,
        "schema": "marts",
        "table": "customer_orders",
        "columns": ["user_id", "name", "orders"],
    }
    assert first.inlets[0].uri == "duckdb://warehouse/marts/customer_orders"


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        ("  stg_orders:\n", "  nope:\n", "22:5: Model 'nope' is not in the manifest"),
        ("  stg_orders:\n", "  int_orders:\n", "Model 'int_orders' is ephemeral and builds no relation to read"),
        ("    columns: [user_id, name, orders]", "    columns: []", "resources.user_orders.columns"),
        ("  chunk_size: 1000", "  chunk_size: 0", "8:15: source_kwargs.chunk_size: Input should be greater than 0"),
        ("  chunk_size: 1000", "  chunk_sise: 1000", "8:15: source_kwargs.chunk_sise: Extra inputs are not permitted"),
        ("cursor_path: order_id,", "cursor_path: order_id, last_value_func: median,", "last_value_func"),
        ("  manifest: dbt/manifests/demo.json", "  manifest: nope.json", "7:13: Manifest 'nope.json' does not exist"),
        ("cursor_path: order_id,", "cursor_path: data.order_id,", "Cursor path 'data.order_id' must be a column name"),
        (
            "  manifest: dbt/manifests/demo.json",
            "  manifest: dbt/manifests/demo.json\n  dataset: marts",
            "7:3: A connection read for its relations names them by a manifest or a dataset, one of the two",
        ),
    ],
)
def test_an_invalid_relations_read_is_an_import_error_on_it(tmp_path: Path, old: str, new: str, expected: str) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / RELATIONS_SPEC, old=old, new=new)

    assert expected in load_dagbag(bundle).import_errors[RELATIONS_SPEC]


def test_a_relation_read_requires_at_least_one_resource(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / RELATIONS_SPEC,
        old="""\
resources:
  user_orders:
    columns: [user_id, name, orders]
    hints:
      table_name: customers
      primary_key: [user_id]
      write_disposition: merge
  stg_orders:
    hints:
      incremental: {cursor_path: order_id, row_order: asc}
""",
        new="",
    )

    error = load_dagbag(bundle).import_errors[RELATIONS_SPEC]
    assert "A connection read for its relations needs at least one resource" in error


def test_a_relation_read_cannot_loop(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / RELATIONS_SPEC, old="dataset: crm\n", new="dataset: crm\nloop: {max_iterations: 3}\n")

    error = load_dagbag(bundle).import_errors[RELATIONS_SPEC]
    assert "A loop repeats a dlt source's loads; a relation read has no initial snapshot to continue" in error


def test_a_connection_read_for_relations_must_hold_them(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "airloom.yaml",
        old="  warehouse:\n    type: duckdb\n    config: {credentials: /tmp/airloom/warehouse.duckdb}",
        new="  warehouse:\n    type: filesystem\n    config: {bucket_url: gs://lake}",
    )

    assert (
        "5:9: Connection 'warehouse' is a filesystem destination, which holds no relations"
        in (load_dagbag(bundle).import_errors[RELATIONS_SPEC])
    )


def test_a_loop_repeats_the_loads_until_no_initial_snapshot_is_pending(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="dataset: demo\n",
        new="dataset: demo\nloop:\n  max_iterations: 40\n",
    )

    dag = load_dagbag(bundle).dags["dlt__demo"]

    group = dag.task_group_dict["load_loop"]
    assert group.max_iterations == 40
    gate = dag.get_task("load_loop.is_snapshot_complete")
    assert gate.upstream_task_ids == {"load_loop.load"}
    assert gate.trigger_rule == TriggerRule.NONE_FAILED
    assert "load_loop.check_snapshot" not in dag.task_dict


def test_a_loop_gate_can_run_on_another_executor_and_queue(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "dags/demo/dlt__demo.airloom.yaml",
        old="dataset: demo\n",
        new="dataset: demo\nloop:\n  max_iterations: 40\n  executor: LocalExecutor\n  queue: default\n",
    )

    gate = load_dagbag(bundle).dags["dlt__demo"].get_task("load_loop.is_snapshot_complete")

    assert gate.executor == "LocalExecutor"
    assert gate.queue == "default"


@pytest.mark.parametrize(
    ("loop", "expected"),
    [
        ("{max_iterations: 0}", "15:24: loop.max_iterations: Input should be greater than 0"),
        ("{}", "15:7: loop.max_iterations: Field required"),
        ("{max_iterations: 3, until: done}", "15:34: loop.until: Extra inputs are not permitted"),
    ],
)
def test_an_invalid_loop_fails(tmp_path: Path, loop: str, expected: str) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / "dags/demo/dlt__demo.airloom.yaml", old="dataset: demo\n", new=f"dataset: demo\nloop: {loop}\n")

    assert expected in load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]

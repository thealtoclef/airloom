"""`kind: dbt` builds a Cosmos task group from the pinned manifest, with one asset per relation it builds."""

from __future__ import annotations

from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag

from tests._helpers import copy_bundle, load_dagbag, rewrite

SPEC = "dags/demo/dbt__demo.airloom.yaml"


def build_error(bundle: Path) -> str:
    return load_dagbag(bundle).import_errors[SPEC]


def test_each_model_is_a_task_rendered_by_cosmos(dagbag: DagBag) -> None:
    dag = dagbag.dags["dbt__demo"]
    assert sorted(dag.task_ids) == [
        "demo.int_orders_run",
        "demo.order_statuses_seed",
        "demo.stg_orders_run",
        "demo.stg_users_run",
        "demo.user_orders.run",
        "demo.user_orders.test",
    ]
    assert dag.get_task("demo.user_orders.run").upstream_task_ids == {"demo.int_orders_run", "demo.stg_users_run"}


def test_each_relation_is_an_asset_on_the_task_that_completes_it(dagbag: DagBag) -> None:
    outlets = {t.task_id: [o.uri for o in t.outlets] for t in dagbag.dags["dbt__demo"].tasks}
    assert outlets == {
        "demo.stg_users_run": ["duckdb://warehouse/marts/stg_users"],
        "demo.stg_orders_run": ["duckdb://warehouse/marts/stg_orders"],
        "demo.order_statuses_seed": ["duckdb://warehouse/marts/order_statuses"],
        # ephemeral: no relation, no asset
        "demo.int_orders_run": [],
        # tests run after the model, so consumers wait for them; the asset is named after the alias
        "demo.user_orders.run": [],
        "demo.user_orders.test": ["duckdb://warehouse/marts/customer_orders"],
    }


def test_cosmos_emits_no_assets_of_its_own(dagbag: DagBag) -> None:
    dbt_tasks = [t for t in dagbag.dags["dbt__demo"].tasks if t.task_id != "demo.int_orders_run"]
    assert {t.emit_datasets for t in dbt_tasks} == {False}


def test_without_tests_after_each_model_the_asset_is_on_its_run_task(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / SPEC, old="test_behavior: after_each", new="test_behavior: none")

    dag = load_dagbag(bundle).dags["dbt__demo"]

    assert [o.uri for o in dag.get_task("demo.user_orders_run").outlets] == ["duckdb://warehouse/marts/customer_orders"]


def test_tests_after_all_models_leave_the_asset_on_the_run_task(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / SPEC, old="test_behavior: after_each", new="test_behavior: after_all")

    dag = load_dagbag(bundle).dags["dbt__demo"]

    assert [o.uri for o in dag.get_task("demo.user_orders_run").outlets] == ["duckdb://warehouse/marts/customer_orders"]
    assert dag.get_task("demo.demo_test").outlets == []


def test_exclude_and_test_indirect_selection_reach_cosmos(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / SPEC,
        old="test_behavior: after_each",
        new="test_behavior: after_each\nexclude: [order_statuses]\ntest_indirect_selection: cautious",
    )

    dag = load_dagbag(bundle).dags["dbt__demo"]

    assert "demo.order_statuses_seed" not in dag.task_ids
    assert dag.get_task("demo.user_orders.test").indirect_selection == "cautious"


def test_a_relation_in_another_catalog_is_named_by_its_own(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    manifest = bundle / "dbt/manifests/demo.json"
    rewrite(
        manifest,
        old='"database": "warehouse", "schema": "marts", "name": "stg_users"',
        new='"database": "archive", "schema": "marts", "name": "stg_users"',
    )

    dag = load_dagbag(bundle).dags["dbt__demo"]

    assert [o.uri for o in dag.get_task("demo.stg_users_run").outlets] == ["duckdb://archive/marts/stg_users"]


def test_the_connection_must_be_declared(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / SPEC, old="connection: warehouse", new="connection: lake")

    assert "12:13: Connection 'lake' is not declared in the project file; declared: ['apps', 'demo', 'warehouse']" in (
        build_error(bundle)
    )


def test_a_filesystem_holds_no_relations_to_build(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "airloom.yaml",
        old="  apps:\n    type: duckdb\n    config: {credentials: /tmp/airloom/apps.duckdb}",
        new="  apps:\n    type: filesystem\n    config: {bucket_url: gs://lake}",
    )
    rewrite(bundle / SPEC, old="connection: warehouse", new="connection: apps")

    assert "12:13: Connection 'apps' is a filesystem destination, which holds no relations" in (build_error(bundle))


def test_select_limits_the_rendered_models(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / SPEC, old="test_behavior:", new="select: [stg_users]\ntest_behavior:")

    assert load_dagbag(bundle).dags["dbt__demo"].task_ids == ["demo.stg_users_run"]


def test_full_refresh_is_a_param_passed_to_every_dbt_command(dagbag: DagBag) -> None:
    dag = dagbag.dags["dbt__demo"]
    assert dag.params["full_refresh"] is False
    # string rendering keeps cosmos and kubernetes templated values (env, flags) strings; cosmos reads "False"
    assert dag.render_template_as_native_obj is False
    run_tasks = [t for t in dag.tasks if t.task_id.endswith("run") and t.task_id != "demo.int_orders_run"]
    assert {t.full_refresh for t in run_tasks} == {"{{ params.full_refresh }}"}


def test_spec_params_and_dbt_vars_reach_cosmos(dagbag: DagBag) -> None:
    dag = dagbag.dags["dbt__demo"]
    assert dag.params["lookback_days"] == 2
    assert dag.params.get_param("lookback_days").schema == {"type": "integer", "minimum": 0}
    assert dag.get_task("demo.stg_users_run").vars == {"lookback_days": "{{ params.lookback_days }}"}


def test_defaults_set_supplies_execution_and_operator_args(dagbag: DagBag) -> None:
    task = dagbag.dags["dbt__demo"].get_task("demo.stg_users_run")
    assert type(task).__name__ == "DbtRunLocalOperator"
    assert (task.install_deps, task.queue, task.retries) == (False, "transform", 1)
    assert dagbag.dags["dbt__demo"].tags == {"transform"}


def test_on_warning_callback_is_resolved_from_its_alias(dagbag: DagBag) -> None:
    from airloom_demo.alerts import on_dbt_warning

    assert dagbag.dags["dbt__demo"].get_task("demo.user_orders.test").on_warning_callback is on_dbt_warning


def test_kubernetes_execution_mode_uses_cosmos_kubernetes_operators(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "airloom.yaml",
        old="      execution_mode: local\n      operator_args:\n        install_deps: false\n",
        new=(
            "      execution_mode: kubernetes\n      operator_args:\n        image: dbt:1.11\n        namespace: dbt\n"
            "        get_logs: true\n        pod_template_file: /opt/airflow/pod_templates/dbt.yaml\n"
        ),
    )

    task = load_dagbag(bundle).dags["dbt__demo"].get_task("demo.user_orders.run")

    assert type(task).__name__ == "DbtRunKubernetesOperator"
    assert (task.image, task.namespace, task.pod_template_file) == (
        "dbt:1.11",
        "dbt",
        "/opt/airflow/pod_templates/dbt.yaml",
    )


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        ("test_behavior: after_each", "test_behavior: sometimes", "13:16: test_behavior 'sometimes' is not one of"),
        (
            "test_behavior: after_each",
            "test_behavior: after_each\nexecution_mode: local",
            "execution_mode is set in both the spec and defaults set 'transform'",
        ),
        (
            "test_behavior: after_each",
            "test_behavior: after_each\noperator_args: {install_deps: true}",
            "operator_args keys ['install_deps'] are set in both the spec and defaults set 'transform'",
        ),
        (
            "test_behavior: after_each",
            "test_behavior: after_each\noperator_args: {full_refresh: true}",
            "operator_args: Value error, operator_args ['full_refresh'] are set by airloom",
        ),
        ("on_warning_callback: alert_on_dbt_warning", "on_warning_callback: nope", "Callable 'nope' is not declared"),
        ("lookback_days: {default: 2,", "full_refresh: {default: 2,", "Param 'full_refresh' is set by airloom"),
        ("{default: 2, type: integer", "{default: two, type: integer", "Param 'lookback_days' has an invalid default"),
        ("manifest: dbt/manifests/demo.json", "manifest: dbt/nope.json", "Manifest 'dbt/nope.json' does not exist"),
        ("manifest: dbt/manifests/demo.json", "manifest: dbt/profiles.yml", "Cannot read the dbt manifest"),
    ],
)
def test_invalid_dbt_spec_is_an_import_error_on_it(tmp_path: Path, old: str, new: str, expected: str) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / SPEC, old=old, new=new)

    assert expected in build_error(bundle)


def test_unknown_execution_mode_in_the_defaults_set_points_at_it(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / "airloom.yaml", old="execution_mode: local", new="execution_mode: cloud")

    assert "airloom.yaml:20:23: execution_mode 'cloud' is not one of" in build_error(bundle)


def test_an_unknown_operator_arg_fails_the_build_on_the_spec(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / SPEC, old="test_behavior: after_each", new="test_behavior: after_each\noperator_args: {colour: blue}"
    )

    assert (
        "dbt__demo.airloom.yaml:14:25: operator_args ['colour'] are not arguments of any task Cosmos renders"
        in build_error(bundle)
    )


def test_an_unknown_operator_arg_in_the_defaults_set_points_at_it(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / "airloom.yaml", old="install_deps: false", new="colour: blue")

    assert "airloom.yaml:22:17: operator_args ['colour'] are not arguments of any task Cosmos renders" in build_error(
        bundle
    )


def test_reserved_operator_args_in_the_defaults_set_point_at_it(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / "airloom.yaml", old="install_deps: false", new="emit_datasets: true")

    assert "airloom.yaml:22:9: defaults.transform.cosmos.operator_args: Value error" in build_error(bundle)


def test_dbt_rejects_a_defaults_set_with_dlt_config(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / SPEC, old="defaults: transform", new="defaults: ingest")

    assert "Defaults set 'ingest' has dlt_config, which kind: dbt does not use" in build_error(bundle)

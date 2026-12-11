"""The importer loads specs into DAGs through Airflow's own DagBag."""

from __future__ import annotations

import re
import shutil
from datetime import timedelta
from pathlib import Path

import pytest

from tests.conftest import BUNDLE
from tests.helpers import load_dagbag


@pytest.fixture(scope="module")
def dagbag():
    return load_dagbag(BUNDLE)


def test_bundle_has_no_import_errors(dagbag):
    assert dagbag.import_errors == {}
    assert sorted(dagbag.dags) == ["consumer__demo_orders", "dbt__demo", "dlt__demo", "native__dlt_orders"]


def test_dlt_spec_builds_one_task_per_table_with_its_outlet(dagbag):
    dag = dagbag.dags["dlt__demo"]
    assert {t.task_id: [o.uri for o in t.outlets] for t in dag.tasks} == {
        "users": ["duckdb://warehouse/demo/users"],
        "user_details": ["duckdb://warehouse/demo/user_details"],
        "orders": ["duckdb://warehouse/demo/orders"],
    }
    assert dag.get_task("orders").upstream_task_ids == {"users"}
    assert dag.get_task("user_details").upstream_task_ids == {"users"}
    assert {t.task_id: t.pipeline_name for t in dag.tasks} == {
        "users": "demo__users",
        "user_details": "demo__user_details",
        "orders": "demo__orders",
    }


def test_dlt_schedule_is_a_cron_trigger_in_its_timezone(dagbag):
    from airflow.sdk import CronTriggerTimetable

    timetable = dagbag.dags["dlt__demo"].timetable
    assert isinstance(timetable, CronTriggerTimetable)
    assert (timetable.expression, str(timetable.timezone)) == ("0 2 * * *", "Asia/Ho_Chi_Minh")


def test_cron_and_assets_together_run_on_either(tmp_path):
    from airflow.sdk import AssetOrTimeSchedule

    bundle = tmp_path / "bundle"
    shutil.copytree(BUNDLE, bundle)
    spec = bundle / "dags/demo/dbt__demo.airloom.yaml"
    spec.write_text(spec.read_text().replace("schedule:\n", 'schedule:\n  cron: "0 3 * * *"\n  timezone: UTC\n'))

    timetable = load_dagbag(bundle).dags["dbt__demo"].timetable
    assert isinstance(timetable, AssetOrTimeSchedule)
    assert sorted(a.uri for a in timetable.asset_condition.objects) == [
        "duckdb://warehouse/demo/orders",
        "duckdb://warehouse/demo/users",
    ]


def test_dlt_dag_has_a_refresh_param_rendered_natively(dagbag):
    dag = dagbag.dags["dlt__demo"]
    assert dag.params["refresh"] is None
    assert dag.params.get_param("refresh").schema["enum"] == [None, "drop_sources", "drop_resources", "drop_data"]
    assert dag.render_template_as_native_obj is True
    assert {t.refresh for t in dag.tasks} == {"{{ params.refresh }}"}


def test_secrets_are_passed_as_references(dagbag):
    assert {t.task_id: t.source_secrets for t in dagbag.dags["dlt__demo"].tasks} == {
        table: {"api_token": {"env": "AIRLOOM_DEMO_TOKEN"}} for table in ("users", "user_details", "orders")
    }


def test_dlt_config_combines_the_spec_and_its_defaults_set(dagbag):
    configs = [t.dlt_config for t in dagbag.dags["dlt__demo"].tasks]
    assert configs == [{"normalize.loader_file_format": "jsonl", "runtime.dlthub_telemetry": False}] * 3


def test_dbt_rejects_a_defaults_set_with_dlt_config(tmp_path):
    bundle = tmp_path / "bundle"
    shutil.copytree(BUNDLE, bundle)
    spec = bundle / "dags/demo/dbt__demo.airloom.yaml"
    spec.write_text(spec.read_text().replace("owner: data-platform\n", "owner: data-platform\ndefaults: ingest\n"))

    error = load_dagbag(bundle).import_errors["dags/demo/dbt__demo.airloom.yaml"]
    assert "Defaults set 'ingest' has dlt_config, which kind: dbt does not use" in error


@pytest.mark.parametrize(("value", "mode"), [(None, None), ("drop_data", "drop_data")])
def test_refresh_mode_is_parsed(value, mode):
    from airloom.operators.dlt import parse_refresh_mode

    assert parse_refresh_mode(value) == mode


def test_unknown_refresh_mode_fails():
    from airloom.operators.dlt import parse_refresh_mode

    with pytest.raises(ValueError, match="Refresh 'None' is not one of"):
        parse_refresh_mode("None")


def test_defaults_set_is_applied_explicitly(dagbag):
    from airloom_demo.alerts import on_failure

    task = dagbag.dags["dlt__demo"].get_task("users")
    assert (task.retries, task.retry_delay, task.queue) == (2, timedelta(seconds=300), "ingest")
    assert task.owner == "data-platform"
    assert task.on_failure_callback == [on_failure]
    assert dagbag.dags["dlt__demo"].tags == {"ingest"}


@pytest.mark.parametrize(
    ("default_args", "expected"),
    [
        ("  colour: blue\n", "default_args 'colour' is not an argument of Airflow's BaseOperator"),
        ("  task_id: x\n", "default_args 'task_id' is set by airloom"),
        ("  execution_timeout: an hour\n", "default_args 'execution_timeout' is a duration in seconds"),
        ("  on_success_callback: nope\n", "Callable 'nope' is not declared in the project file"),
    ],
)
def test_invalid_default_args_are_errors_naming_the_defaults_set(tmp_path, default_args, expected):
    bundle = tmp_path / "bundle"
    shutil.copytree(BUNDLE, bundle)
    defaults = bundle / "defaults/ingest.yaml"
    defaults.write_text(defaults.read_text().replace("default_args:\n", "default_args:\n" + default_args))

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]
    assert re.search(rf"defaults/ingest\.yaml:2:\d+: {re.escape(expected)}", error)


def test_dag_fileloc_and_code_tab_point_at_the_yaml(dagbag):
    dag = dagbag.dags["dlt__demo"]
    assert dag.fileloc.endswith("dags/demo/dlt__demo.airloom.yaml")
    source = dagbag.dag_source_codes["dlt__demo"]
    assert source.language == "yaml"
    assert source.source_code == (BUNDLE / "dags/demo/dlt__demo.airloom.yaml").read_text()


def test_dbt_spec_builds_cosmos_task_group(dagbag):
    dag = dagbag.dags["dbt__demo"]
    assert "demo" in dag.task_group.children
    assert {"demo.stg_users_run", "demo.stg_orders_run", "demo.user_orders_run"} <= set(dag.task_ids)
    upstream = sorted(a.uri for a in dag.timetable.asset_condition.objects)
    assert upstream == ["duckdb://warehouse/demo/orders", "duckdb://warehouse/demo/users"]


def test_importer_kwargs_arrive():
    from airflow.sdk.importers.base import get_importer_registry, reset_importer_registry

    from airloom.importer import AirloomDagImporter

    reset_importer_registry()
    registry = get_importer_registry("airloom-test")
    registry.warm_importers()
    [airloom] = [i for i in registry._ordered_importers if isinstance(i, AirloomDagImporter)]
    assert (airloom.project_file, airloom.environment) == ("airloom.yaml", "dev")
    assert airloom.supported_extensions == [".airloom.yaml"]


def test_path_routing_sees_only_the_last_suffix():
    """Airflow's path-based lookup uses `Path.suffix`; DagBag routes by listing, so this is harmless."""
    from airflow.sdk.importers.base import get_importer_registry, reset_importer_registry
    from airflow.sdk.importers.yaml_importer import YamlDagImporter

    reset_importer_registry()
    importer = get_importer_registry("airloom-test").get_importer(BUNDLE / "dags/demo/dlt__demo.airloom.yaml")
    assert isinstance(importer, YamlDagImporter)


def test_spec_files_are_listed_only_by_airloom():
    from airflow.dag_processing.bundles.local import LocalDagBundle
    from airflow.sdk.importers.base import get_importer_registry, reset_importer_registry

    reset_importer_registry()
    bundle = LocalDagBundle(name="airloom-test", path=str(BUNDLE))
    listed = {
        Path(repr(item)).relative_to(BUNDLE).as_posix(): type(importer).__name__
        for importer, item in get_importer_registry("airloom-test").list_dag_definitions(bundle, safe_mode=True)
    }
    assert listed == {
        "dags/demo/consumer.py": "PythonDagImporter",
        "dags/demo/dbt__demo.airloom.yaml": "AirloomDagImporter",
        "dags/demo/dlt__demo.airloom.yaml": "AirloomDagImporter",
        "dags/demo/native_dlt.yaml": "YamlDagImporter",
    }


@pytest.mark.parametrize(
    ("mutation", "expected"),
    [
        (lambda s: s.replace("dataset: demo", "dataset: demo\nunknown_key: 1"), "unknown_key: Extra inputs"),
        (lambda s: s.replace("${env.warehouse}", "${env.missing}"), "${env.missing} is not defined"),
        (lambda s: s.replace("defaults: ingest", "defaults: nope"), "Defaults set 'nope' is not declared"),
        (lambda s: s.replace("source: demo", "source: nope"), "Source 'nope' is not declared in the project file"),
        (lambda s: s.replace("bootstrap: users", "bootstrap: nope"), "Bootstrap table 'nope'"),
        (lambda s: s + "  :\n bad", "Invalid YAML"),
        (lambda s: s.replace("  timezone: Asia/Ho_Chi_Minh\n", ""), "cron and timezone are set together"),
        (lambda s: s.replace("Asia/Ho_Chi_Minh", "Nope/Zone"), "Unknown timezone 'Nope/Zone'"),
        (lambda s: s.replace('"0 2 * * *"', '"every day"'), "Invalid cron 'every day'"),
        (lambda s: s.replace("  normalize.", "  runtime.dlthub_telemetry: true\n  normalize."), "set in both the spec"),
        (
            lambda s: s.replace("  normalize.", "  load.raise_on_failed_jobs: false\n  normalize."),
            "set by the operator",
        ),
    ],
)
def test_broken_spec_is_an_import_error_on_that_file(tmp_path, mutation, expected):
    bundle = tmp_path / "bundle"
    shutil.copytree(BUNDLE, bundle)
    spec = bundle / "dags/demo/dlt__demo.airloom.yaml"
    spec.write_text(mutation(spec.read_text()))

    bag = load_dagbag(bundle)

    assert list(bag.import_errors) == ["dags/demo/dlt__demo.airloom.yaml"]
    assert expected in bag.import_errors["dags/demo/dlt__demo.airloom.yaml"]
    assert "dlt__demo" not in bag.dags
    assert {"dbt__demo", "consumer__demo_orders", "native__dlt_orders"} <= set(bag.dags)


@pytest.mark.parametrize(
    ("mutation", "position"),
    [
        (lambda s: s.replace("Asia/Ho_Chi_Minh", "Nope/Zone"), "7:13: Unknown timezone 'Nope/Zone'"),
        (lambda s: s.replace("bootstrap: users", "bootstrap: nope"), "17:12: Bootstrap table 'nope'"),
        (lambda s: s.replace("${env.warehouse}", "${env.missing}"), "15:14: ${env.missing} is not defined"),
        (
            lambda s: s.replace("{primary_key: [id], write_disposition: merge}", "{write_disposition: sometimes}"),
            "22:32: tables.orders.hints.write_disposition",
        ),
    ],
)
def test_errors_point_at_the_line_and_column_of_the_value(tmp_path, mutation, position):
    bundle = tmp_path / "bundle"
    shutil.copytree(BUNDLE, bundle)
    spec = bundle / "dags/demo/dlt__demo.airloom.yaml"
    spec.write_text(mutation(spec.read_text()))

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]
    assert f"dlt__demo.airloom.yaml:{position}" in error


def test_each_validation_error_gets_its_own_line(tmp_path):
    bundle = tmp_path / "bundle"
    shutil.copytree(BUNDLE, bundle)
    spec = bundle / "dags/demo/dlt__demo.airloom.yaml"
    spec.write_text(spec.read_text().replace("owner: data-platform\n", "").replace("dataset: demo", "dataset: 1-bad"))

    lines = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"].splitlines()
    assert [line.split(".yaml:")[1].split(": ")[0:2] for line in lines] == [
        ["1:1", "owner"],
        ["15:10", "dataset"],
    ]


def test_unimportable_source_is_an_import_error_on_the_spec(tmp_path):
    bundle = tmp_path / "bundle"
    shutil.copytree(BUNDLE, bundle)
    project_file = bundle / "airloom.yaml"
    project_file.write_text(project_file.read_text().replace("airloom_demo.sources:demo_source", "nope.module:src"))

    bag = load_dagbag(bundle)

    assert "Cannot import source 'nope.module:src'" in bag.import_errors["dags/demo/dlt__demo.airloom.yaml"]


def test_unsafe_discovery_also_hands_specs_to_yaml_importer():
    """
    Known limitation: with dag_discovery_safe_mode off, YamlDagImporter lists every `.yaml`,
    including specs, and reports them as import errors. Keep safe mode on (the default).
    """
    from airflow.dag_processing.bundles.local import LocalDagBundle
    from airflow.sdk.importers.base import get_importer_registry, reset_importer_registry

    reset_importer_registry()
    bundle = LocalDagBundle(name="airloom-test", path=str(BUNDLE))
    owners = [
        type(importer).__name__
        for importer, item in get_importer_registry("airloom-test").list_dag_definitions(bundle, safe_mode=False)
        if repr(item).endswith("dlt__demo.airloom.yaml")
    ]
    assert sorted(owners) == ["AirloomDagImporter", "YamlDagImporter"]

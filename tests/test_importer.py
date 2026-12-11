"""The importer loads specs into DAGs through Airflow's own DagBag."""

from __future__ import annotations

import shutil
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


def test_dlt_spec_builds_one_task_per_tasks_entry_with_outlets(dagbag):
    dag = dagbag.dags["dlt__demo"]
    assert sorted(dag.task_ids) == ["orders", "users"]
    outlets = {t.task_id: sorted(o.uri for o in t.outlets) for t in dag.tasks}
    assert outlets == {
        "users": ["duckdb://local/demo/user_details", "duckdb://local/demo/users"],
        "orders": ["duckdb://local/demo/orders"],
    }
    assert dag.get_task("orders").upstream_task_ids == {"users"}
    assert {t.task_id: t.pipeline_name for t in dag.tasks} == {
        "users": "demo__users",
        "orders": "demo__orders",
    }


def test_defaults_set_is_applied_explicitly(dagbag):
    from airloom_demo.alerts import on_failure

    task = dagbag.dags["dlt__demo"].get_task("users")
    assert task.retries == 2
    assert task.owner == "data-platform"
    assert task.on_failure_callback == [on_failure]
    assert dagbag.dags["dlt__demo"].tags == {"ingest"}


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
    assert upstream == ["duckdb://local/demo/orders", "duckdb://local/demo/users"]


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
        (lambda s: s.replace("bootstrap: users", "bootstrap: nope"), "Bootstrap task 'nope'"),
        (lambda s: s + "  :\n bad", "Invalid YAML"),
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

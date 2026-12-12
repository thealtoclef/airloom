"""The importer lists, routes and loads spec files, and turns invalid specs into positioned import errors."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag

from tests._helpers import copy_bundle, load_dagbag, rewrite
from tests.conftest import BUNDLE, IMPORTER_CONFIGS, YAML_IMPORTER_CONFIGS


def test_bundle_has_no_import_errors(dagbag: DagBag) -> None:
    assert dagbag.import_errors == {}
    assert sorted(dagbag.dags) == [
        "consumer__demo_orders",
        "dbt__demo",
        "dlt__demo",
        "reverse_etl__demo",
    ]


def test_dag_fileloc_and_code_tab_point_at_the_yaml(dagbag: DagBag) -> None:
    dag = dagbag.dags["dlt__demo"]
    assert dag.fileloc.endswith("dags/demo/dlt__demo.airloom.yaml")
    source = dagbag.dag_source_codes["dlt__demo"]
    assert source.language == "yaml"
    assert source.source_code == (BUNDLE / "dags/demo/dlt__demo.airloom.yaml").read_text()


def test_importer_kwargs_arrive() -> None:
    from airflow.sdk.importers.base import get_importer_registry, reset_importer_registry

    from airloom.importer import AirloomDagImporter

    reset_importer_registry()
    registry = get_importer_registry("airloom-test")
    registry.warm_importers()
    [airloom] = [i for i in registry._ordered_importers if isinstance(i, AirloomDagImporter)]
    assert airloom.project_file == "airloom.yaml"
    assert airloom.supported_extensions == [".airloom.yaml"]


def test_spec_files_are_listed_only_by_airloom() -> None:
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
        "dags/demo/reverse_etl__demo.airloom.yaml": "AirloomDagImporter",
    }


@pytest.mark.parametrize(
    ("mutation", "expected"),
    [
        (lambda s: s.replace("dataset: demo", "dataset: demo\nunknown_key: 1"), "unknown_key: Extra inputs"),
        (lambda s: s.replace("destination: warehouse", "destination: lake"), "Connection 'lake' is not declared"),
        (lambda s: s.replace("defaults: ingest", "defaults: nope"), "Defaults set 'nope' is not declared"),
        (lambda s: s.replace("source: demo", "source: nope"), "Connection 'nope' is not declared in the project file"),
        (lambda s: s.replace("bootstrap: users", "bootstrap: nope"), "Bootstrap table 'nope'"),
        (lambda s: s + "  :\n bad", "Invalid YAML"),
        (lambda s: s.replace("dataset: demo", "dataset: demo\ndataset: shop"), "Duplicate key 'dataset'"),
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
def test_broken_spec_is_an_import_error_on_that_file(tmp_path: Path, mutation, expected) -> None:
    bundle = copy_bundle(tmp_path)
    spec = bundle / "dags/demo/dlt__demo.airloom.yaml"
    spec.write_text(mutation(spec.read_text()))

    bag = load_dagbag(bundle)

    assert list(bag.import_errors) == ["dags/demo/dlt__demo.airloom.yaml"]
    assert expected in bag.import_errors["dags/demo/dlt__demo.airloom.yaml"]
    assert "dlt__demo" not in bag.dags
    assert {"dbt__demo", "consumer__demo_orders"} <= set(bag.dags)


@pytest.mark.parametrize(
    ("mutation", "position"),
    [
        (lambda s: s.replace("Asia/Ho_Chi_Minh", "Nope/Zone"), "7:13: Unknown timezone 'Nope/Zone'"),
        (lambda s: s.replace("bootstrap: users", "bootstrap: nope"), "15:12: Bootstrap table 'nope'"),
        (
            lambda s: s.replace("destination: warehouse", "destination: lake"),
            "13:14: Connection 'lake' is not declared",
        ),
        (
            lambda s: s.replace("{primary_key: [id], write_disposition: merge}", "{write_disposition: sometimes}"),
            "20:32: tables.orders.hints.write_disposition",
        ),
    ],
)
def test_errors_point_at_the_line_and_column_of_the_value(tmp_path: Path, mutation, position) -> None:
    bundle = copy_bundle(tmp_path)
    spec = bundle / "dags/demo/dlt__demo.airloom.yaml"
    spec.write_text(mutation(spec.read_text()))

    error = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"]
    assert f"dlt__demo.airloom.yaml:{position}" in error


def test_each_validation_error_gets_its_own_line(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    spec = bundle / "dags/demo/dlt__demo.airloom.yaml"
    spec.write_text(spec.read_text().replace("owner: data-platform\n", "").replace("dataset: demo", "dataset: 1-bad"))

    lines = load_dagbag(bundle).import_errors["dags/demo/dlt__demo.airloom.yaml"].splitlines()
    assert [line.split(".yaml:")[1].split(": ")[0:2] for line in lines] == [
        ["1:1", "owner"],
        ["13:10", "dataset"],
    ]


def test_airflows_yaml_importer_cannot_share_a_bundle_with_airloom(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Airflow 3.4's YAML importer lists every `.yaml` when safe mode is off, as on workers, so a worker loses the
    spec's Dag to its import error. The README says so; when this fails, Airflow fixed it and the note can go.
    """
    from airflow.dag_processing.dagbag import BundleDagBag
    from airflow.sdk.importers.base import reset_importer_registry

    monkeypatch.setenv(
        "AIRFLOW__DAG_PROCESSOR__DAG_IMPORTER_CONFIGS", json.dumps(IMPORTER_CONFIGS + YAML_IMPORTER_CONFIGS)
    )
    reset_importer_registry()
    bundle = copy_bundle(tmp_path)
    spec = bundle / "dags/demo/reverse_etl__demo.airloom.yaml"

    bag = BundleDagBag(dag_folder=spec, safe_mode=False, load_op_links=False, bundle_path=bundle, bundle_name="dags")

    assert bag.dags == {}
    assert "missing required key '$schema'" in bag.import_errors["dags/demo/reverse_etl__demo.airloom.yaml"]
    monkeypatch.undo()
    reset_importer_registry()


def test_a_connection_airloom_cannot_locate_is_an_error_at_its_line_for_every_spec(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(
        bundle / "airloom.yaml",
        old="    type: duckdb\n    config: {credentials: /tmp/airloom/apps.duckdb}",
        new="    type: weaviate",
    )

    errors = load_dagbag(bundle).import_errors

    assert sorted(errors) == [
        "dags/demo/dbt__demo.airloom.yaml",
        "dags/demo/dlt__demo.airloom.yaml",
        "dags/demo/reverse_etl__demo.airloom.yaml",
    ]
    assert all(
        "airloom.yaml:30:5: airloom has no asset URI convention for destination type 'weaviate'" in error
        for error in errors.values()
    )


@pytest.mark.parametrize(
    ("old", "new", "expected"),
    [
        (
            "    type: airloom_demo.sources:demo_source\n",
            "    type: airloom_demo.sources:demo_source\n    staging: {type: filesystem}\n",
            "airloom.yaml:26:14: A dlt source has no staging; staging is a destination's",
        ),
        (
            "    type: airloom_demo.sources:demo_source\n",
            "    type: airloom_demo.sources:demo-source\n",
            "airloom.yaml:25:11: Source type 'airloom_demo.sources:demo-source' is not an import path",
        ),
        (
            "    config: {credentials: /tmp/airloom/apps.duckdb}",
            "    config: {credentials: /tmp/airloom/apps.duckdb}\n    secrets: {password: {env: X}}",
            "airloom.yaml:32:14: connections.apps.secrets: Extra inputs are not permitted",
        ),
    ],
)
def test_a_connection_sets_only_what_its_type_takes(tmp_path: Path, old: str, new: str, expected: str) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / "airloom.yaml", old=old, new=new)

    errors = load_dagbag(bundle).import_errors

    assert errors
    assert all(expected in error for error in errors.values())


def test_a_dlt_source_holds_no_relations_to_build(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    rewrite(bundle / "dags/demo/dbt__demo.airloom.yaml", old="connection: warehouse", new="connection: demo")

    assert (
        "12:13: Connection 'demo' is a dlt source (airloom_demo.sources:demo_source), not a destination"
        in (load_dagbag(bundle).import_errors["dags/demo/dbt__demo.airloom.yaml"])
    )


def test_a_worker_imports_one_spec_with_the_bundle_root_as_its_bundle(tmp_path: Path) -> None:
    from airflow.dag_processing.dagbag import BundleDagBag
    from airflow.sdk.importers.base import reset_importer_registry

    bundle = copy_bundle(tmp_path)
    spec = bundle / "dags/demo/reverse_etl__demo.airloom.yaml"
    reset_importer_registry()

    # as Airflow's task runner parses a task's Dag: the spec file as the folder, the bundle root as the bundle
    bag = BundleDagBag(dag_folder=spec, safe_mode=False, load_op_links=False, bundle_path=bundle, bundle_name="dags")

    assert (sorted(bag.dags), bag.import_errors) == (["reverse_etl__demo"], {})

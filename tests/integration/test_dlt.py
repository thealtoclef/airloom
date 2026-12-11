"""
End to end: a real metadata DB, a real dlt load, a real asset trigger.

Slow (about a minute); run with `uv run pytest -m e2e`.
"""

from __future__ import annotations

import contextlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

from tests.conftest import AIRFLOW_ENV, BUNDLE, SOURCES

pytestmark = pytest.mark.e2e
AIRFLOW = str(Path(sys.executable).parent / "airflow")


@pytest.fixture(scope="module")
def deployment(tmp_path_factory):
    root = tmp_path_factory.mktemp("e2e")
    bundle = root / "bundle"
    shutil.copytree(BUNDLE, bundle)
    (bundle / "envs/dev.yaml").write_text(
        "warehouse:\n  type: duckdb\n"
        f"  config: {{credentials: {root / 'warehouse.duckdb'}}}\n"
        "  asset_uri: duckdb://warehouse/{dataset}/{table}\n"
    )
    # a failure should fail fast rather than wait out the defaults set's retry delay
    (bundle / "defaults/ingest.yaml").write_text(
        "default_args:\n  retries: 0\n  on_failure_callback: alert_on_failure\n"
    )
    env = {
        **os.environ,
        **AIRFLOW_ENV,
        "AIRFLOW_HOME": str(root / "home"),
        "AIRFLOW__CORE__DAGS_FOLDER": str(bundle),
        "PYTHONPATH": str(SOURCES),
        "AIRLOOM_DEMO_TOKEN": "demo-token",
    }

    def airflow(*args: str, timeout: int = 300) -> subprocess.CompletedProcess:
        return subprocess.run([AIRFLOW, *args], check=False, env=env, capture_output=True, text=True, timeout=timeout)

    assert airflow("db", "migrate").returncode == 0
    assert airflow("dags", "reserialize").returncode == 0
    return root, airflow


def query(root: Path, sql: str) -> list[tuple]:
    with sqlite3.connect(root / "home" / "airflow.db") as conn:
        return conn.execute(sql).fetchall()


def test_specs_are_serialized_without_import_errors(deployment):
    root, airflow = deployment
    listed = json.loads(airflow("dags", "list", "-o", "json").stdout)
    assert {d["dag_id"] for d in listed} == {
        "consumer__demo_orders",
        "dbt__demo",
        "dlt__demo",
        "native__dlt_orders",
    }
    assert query(root, "select count(*) from import_error") == [(0,)]


def test_dlt_task_triggers_asset_scheduled_python_dag(deployment):
    root, airflow = deployment
    assert airflow("dags", "unpause", "consumer__demo_orders").returncode == 0

    result = airflow("dags", "test", "dlt__demo")
    assert result.returncode == 0, result.stdout[-3000:]
    assert "Loading table users with pipeline demo__users, refresh None" in result.stdout + result.stderr
    assert query(root, "select task_id, state from task_instance where dag_id='dlt__demo' order by 1") == [
        ("orders", "success"),
        ("user_details", "success"),
        ("users", "success"),
    ]
    assert query(root, "select a.uri from asset_event e join asset a on a.id = e.asset_id order by 1") == [
        ("duckdb://warehouse/demo/orders",),
        ("duckdb://warehouse/demo/user_details",),
        ("duckdb://warehouse/demo/users",),
    ]

    # each task owns a schema named after its pipeline
    with duckdb.connect(str(root / "warehouse.duckdb"), read_only=True) as warehouse:
        schemas = warehouse.sql("select distinct schema_name from demo._dlt_version order by 1").fetchall()
    assert schemas == [("demo__orders",), ("demo__user_details",), ("demo__users",)]

    with contextlib.suppress(subprocess.TimeoutExpired):
        airflow("scheduler", "--num-runs", "2", timeout=120)
    assert ("consumer__demo_orders", "asset_triggered") in query(root, "select dag_id, run_type from dag_run")


def test_refresh_param_reaches_dlt(deployment):
    _, airflow = deployment
    result = airflow("dags", "test", "dlt__demo", "--conf", json.dumps({"refresh": "drop_sources"}))
    assert result.returncode == 0, result.stdout[-3000:]
    # `dags test` runs the tasks in-process and logs to stdout
    output = result.stdout + result.stderr
    for table in ("users", "user_details", "orders"):
        assert f"Loading table {table} with pipeline demo__{table}, refresh drop_sources" in output

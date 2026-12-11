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
        f"warehouse:\n  type: duckdb\n  project: local\n  location: {root / 'warehouse.duckdb'}\n"
    )
    # a failure should fail fast rather than wait out the defaults set's retry delay
    (bundle / "defaults/ingest.yaml").write_text("retries: 0\non_failure_callback: alert_on_failure\n")
    env = {
        **os.environ,
        **AIRFLOW_ENV,
        "AIRFLOW_HOME": str(root / "home"),
        "AIRFLOW__CORE__DAGS_FOLDER": str(bundle),
        "PYTHONPATH": str(SOURCES),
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
    assert query(root, "select task_id, state from task_instance where dag_id='dlt__demo' order by 1") == [
        ("orders", "success"),
        ("users", "success"),
    ]
    assert query(root, "select a.uri from asset_event e join asset a on a.id = e.asset_id order by 1") == [
        ("duckdb://local/demo/orders",),
        ("duckdb://local/demo/user_details",),
        ("duckdb://local/demo/users",),
    ]

    with contextlib.suppress(subprocess.TimeoutExpired):
        airflow("scheduler", "--num-runs", "2", timeout=120)
    assert ("consumer__demo_orders", "asset_triggered") in query(root, "select dag_id, run_type from dag_run")

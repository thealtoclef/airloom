"""
Integration-tier fixtures: a deployment of the sample bundle on a real Airflow metadata DB.

Tasks run through `airflow dags test` in a subprocess, with its own Airflow home, so each run goes through the
importer, serialization and the Task SDK the way a worker runs it. dbt runs from its own virtualenv, as Cosmos
recommends, so its pins never meet Airflow's.
"""

from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import pytest

from tests._helpers import copy_bundle, rewrite
from tests.conftest import AIRFLOW_ENV, FIXTURES, SOURCES

AIRFLOW = str(Path(sys.executable).parent / "airflow")
# the latest dbt 1.x with its DuckDB adapter
DBT_REQUIREMENTS = ("dbt-core==1.12.8", "dbt-duckdb==1.11.1")
DBT_PROJECT = FIXTURES / "dbt_projects" / "demo"
SNAPSHOT_SPEC = """\
kind: dlt
dag_id: dlt__snapshot
owner: data-platform
defaults: ingest
schedule:
  cron: "0 3 * * *"
  timezone: Asia/Ho_Chi_Minh
connections:
  snapshot:
    type: snapshot_loop:snapshot_source
source: snapshot
destination: warehouse
dataset: snapshot
loop:
  max_iterations: 2
"""


@dataclass(frozen=True)
class Deployment:
    root: Path
    bundle: Path
    warehouse: Path
    apps: Path
    airflow: Callable[..., subprocess.CompletedProcess[str]]

    def query_metadata(self, sql: str) -> list[tuple]:
        with sqlite3.connect(self.root / "home" / "airflow.db") as conn:
            return conn.execute(sql).fetchall()


@pytest.fixture(scope="session")
def dbt_executable(request: pytest.FixtureRequest) -> Path:
    """A virtualenv with dbt, kept in pytest's cache across runs and rebuilt when the pins change."""
    venv = request.config.cache.mkdir("dbt-" + "-".join(DBT_REQUIREMENTS).replace("==", "_"))
    executable = venv / "bin" / "dbt"
    if not executable.exists():
        subprocess.run(["uv", "venv", "--quiet", "--allow-existing", str(venv)], check=True)
        subprocess.run(
            ["uv", "pip", "install", "--quiet", "--python", str(venv / "bin" / "python"), *DBT_REQUIREMENTS],
            check=True,
        )
    return executable


@pytest.fixture(scope="session")
def deployment(tmp_path_factory: pytest.TempPathFactory, dbt_executable: Path) -> Deployment:
    root = tmp_path_factory.mktemp("deployment")
    bundle = copy_bundle(root)
    warehouse = root / "warehouse.duckdb"
    rewrite(bundle / "airloom.yaml", old="/tmp/airloom/warehouse.duckdb", new=str(warehouse))
    rewrite(bundle / "airloom.yaml", old="/tmp/airloom/apps.duckdb", new=str(root / "apps.duckdb"))
    # a failure should fail fast rather than wait out the defaults set's retry delay
    rewrite(bundle / "airloom.yaml", old="retries: 2", new="retries: 0")
    rewrite(bundle / "airloom.yaml", old="retries: 1", new="retries: 0")
    spec = bundle / "dags/demo/dbt__demo.airloom.yaml"
    rewrite(spec, old="project_dir: /opt/dbt/demo", new=f"project_dir: {DBT_PROJECT}")
    rewrite(spec, old="dbt_executable: dbt", new=f"dbt_executable: {dbt_executable}")
    # a looped dlt DAG over a source whose snapshot takes three runs, two iterations per DAG run
    (bundle / "dags/demo/dlt__snapshot.airloom.yaml").write_text(SNAPSHOT_SPEC)
    env = {
        **os.environ,
        **AIRFLOW_ENV,
        "AIRFLOW_HOME": str(root / "home"),
        "AIRFLOW__CORE__DAGS_FOLDER": str(bundle),
        "PYTHONPATH": os.pathsep.join([str(SOURCES), str(Path(__file__).parent / "sources")]),
        "SOURCES__DEMO__API_TOKEN": "demo-token",
        "AIRLOOM_DEMO_DUCKDB": str(warehouse),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }

    def airflow(*args: str, timeout: int = 300) -> subprocess.CompletedProcess[str]:
        return subprocess.run([AIRFLOW, *args], check=False, env=env, capture_output=True, text=True, timeout=timeout)

    assert airflow("db", "migrate").returncode == 0
    assert airflow("dags", "reserialize").returncode == 0
    return Deployment(root=root, bundle=bundle, warehouse=warehouse, apps=root / "apps.duckdb", airflow=airflow)


@pytest.fixture(scope="session")
def loaded(deployment: Deployment) -> subprocess.CompletedProcess[str]:
    """One run of the dlt DAG, which the dbt and reverse ETL runs read from."""
    # Airflow queues asset-triggered runs only for DAGs that are active when the event happens
    assert deployment.airflow("dags", "unpause", "consumer__demo_orders").returncode == 0
    result = deployment.airflow("dags", "test", "dlt__demo")
    assert result.returncode == 0, result.stdout[-3000:]
    return result


@pytest.fixture(scope="session")
def transformed(deployment: Deployment, loaded: subprocess.CompletedProcess[str]) -> subprocess.CompletedProcess[str]:
    """One run of the dbt DAG over the loaded tables, which the reverse ETL run reads from."""
    result = deployment.airflow("dags", "test", "dbt__demo", timeout=600)
    assert result.returncode == 0, (result.stdout + result.stderr)[-5000:]
    return result

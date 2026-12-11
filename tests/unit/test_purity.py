"""Builds are deterministic and have no side effects."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from tests.conftest import AIRFLOW_ENV, BUNDLE, PROBES, SOURCES

PROBE = PROBES / "build_probe.py"


def run_probe(*, bundle: Path, airflow_home: Path, hash_seed: str) -> dict:
    env = {
        **{k: v for k, v in AIRFLOW_ENV.items() if k != "AIRFLOW_HOME"},
        "AIRFLOW_HOME": str(airflow_home),
        "PATH": "/usr/bin:/bin",
        "HOME": os.environ["HOME"],
        "PYTHONPATH": str(SOURCES),
        "PYTHONHASHSEED": hash_seed,
        "PYTHONDONTWRITEBYTECODE": "1",
    }
    proc = subprocess.run(
        [sys.executable, str(PROBE), str(bundle)], env=env, capture_output=True, text=True, check=False
    )
    assert proc.returncode == 0, proc.stderr[-4000:]
    return json.loads(proc.stdout.strip().splitlines()[-1])


@pytest.fixture(scope="module")
def probes(tmp_path_factory):
    # same airflow home (the processor's dags folder is serialized), different bundle paths and hash seeds
    home = tmp_path_factory.mktemp("home")
    results = []
    for seed in ("1", "4242"):
        bundle = tmp_path_factory.mktemp(f"seed{seed}") / "bundle"
        shutil.copytree(BUNDLE, bundle)
        results.append(run_probe(bundle=bundle, airflow_home=home, hash_seed=seed))
    return results


def test_builds_succeed_with_cleared_environment(probes: list[dict[str, Any]]) -> None:
    for probe in probes:
        assert probe["import_errors"] == {}
        assert sorted(probe["dags"]) == [
            "consumer__demo_orders",
            "dbt__demo",
            "dlt__demo",
            "native__dlt_orders",
            "reverse_etl__demo",
        ]


def test_builds_have_no_side_effects(probes: list[dict[str, Any]]) -> None:
    for probe in probes:
        assert probe["events"] == []


# cosmos 1.16 calls shutil.which("dbt") on every DbtTaskGroup, whatever the config
KNOWN_ENV_READS = {"PATH"}


def test_warm_build_reads_only_airflow_config_from_env(probes: list[dict[str, Any]]) -> None:
    for probe in probes:
        warm = [key.split(":", 1)[1] for key in probe["env_reads"] if key.startswith("warm:")]
        assert {key for key in warm if not key.startswith("AIRFLOW__")} <= KNOWN_ENV_READS


def test_same_files_give_identical_serialized_dags(probes: list[dict[str, Any]]) -> None:
    first, second = probes
    for dag_id in first["dags"]:
        assert first["dags"][dag_id]["hash"] == second["dags"][dag_id]["hash"], dag_id
        assert first["dags"][dag_id]["json"] == second["dags"][dag_id]["json"], dag_id

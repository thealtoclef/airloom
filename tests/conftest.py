"""Configure an isolated Airflow home and the airloom importer before Airflow is imported."""

from __future__ import annotations

import json
import os
import sys
import tempfile
from pathlib import Path

FIXTURES = Path(__file__).parent / "fixtures"
BUNDLE = FIXTURES / "bundle"
# airflow's own yaml dags, in a bundle of their own: its yaml importer cannot share a bundle with airloom's
NATIVE_BUNDLE = FIXTURES / "native_bundle"
SOURCES = FIXTURES / "sources"
PROBES = Path(__file__).parent / "probes"

IMPORTER_CONFIGS = [
    {
        "classpath": "airloom.importer.AirloomDagImporter",
        "extensions": [".airloom.yaml"],
        "kwargs": {"project_file": "airloom.yaml"},
    },
]
YAML_IMPORTER_CONFIGS = [{"classpath": "airflow.sdk.importers.yaml_importer.YamlDagImporter"}]

AIRFLOW_ENV = {
    "AIRFLOW_HOME": tempfile.mkdtemp(prefix="airloom-airflow-home-"),
    "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
    "AIRFLOW__DAG_PROCESSOR__DAG_IMPORTER_CONFIGS": json.dumps(IMPORTER_CONFIGS),
    "AIRFLOW__COSMOS__ENABLE_CACHE": "False",
}
os.environ.update(AIRFLOW_ENV)
sys.path.insert(0, str(SOURCES))

"""
Measure how long one Dag file takes to import, as a worker does before each task.

Usage: python import_time.py <bundle> <relative file>   (run once per file, in a fresh process)
Airflow itself is imported before timing starts, since the worker has already loaded it.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

from airflow.dag_processing.dagbag import DagBag

bundle = Path(sys.argv[1])
target = bundle / sys.argv[2]

bag = DagBag(dag_folder=bundle, bundle_path=bundle, bundle_name="timing", collect_dags=False)
started = time.perf_counter()
dags = bag.process_file(str(target), only_if_updated=False)
cold = time.perf_counter() - started
started = time.perf_counter()
bag.process_file(str(target), only_if_updated=False)
warm = time.perf_counter() - started
assert dags and not bag.import_errors, bag.import_errors
heavy = sorted(m for m in ("dlt", "cosmos", "duckdb", "dbt") if m in sys.modules)
print(
    json.dumps(
        {
            "file": sys.argv[2],
            "cold_ms": round(cold * 1000),
            "warm_ms": round(warm * 1000),
            "heavy_modules": heavy,
        }
    )
)

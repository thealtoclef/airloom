"""DltSourceOperator keeps its constructor-derived outlets in Airflow's own YAML Dags, in a bundle of their own."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag

from tests._helpers import load_dagbag
from tests.conftest import NATIVE_BUNDLE, YAML_IMPORTER_CONFIGS


def load_native_dagbag(bundle: Path, monkeypatch: pytest.MonkeyPatch) -> DagBag:
    """The bundle's Dags with Airflow's YAML importer, registered alone as it must be."""
    from airflow.sdk.importers.base import reset_importer_registry

    monkeypatch.setenv("AIRFLOW__DAG_PROCESSOR__DAG_IMPORTER_CONFIGS", json.dumps(YAML_IMPORTER_CONFIGS))
    bag = load_dagbag(bundle)
    monkeypatch.undo()
    reset_importer_registry()
    return bag


def round_trip_outlets(dag: object, task_id: str) -> list[str]:
    from airflow.serialization.serialized_objects import DagSerialization

    restored = DagSerialization.from_dict(DagSerialization.to_dict(dag))
    return sorted(o.name for o in restored.get_task(task_id).outlets)


def test_a_native_yaml_tasks_outlets_survive_serialization(monkeypatch: pytest.MonkeyPatch) -> None:
    bag = load_native_dagbag(NATIVE_BUNDLE, monkeypatch)

    assert bag.import_errors == {}
    # the alias each table the task writes is emitted through
    assert round_trip_outlets(bag.dags["native__dlt_orders"], "orders") == ["duckdb://warehouse/demo"]


def test_a_specs_outlets_survive_serialization(dagbag: DagBag) -> None:
    assert round_trip_outlets(dagbag.dags["dlt__demo"], "load_first") == ["duckdb://warehouse/demo"]


def test_native_yaml_rejects_explicit_outlets(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Native YAML can't declare outlets, which is why the operator derives them itself."""
    bundle = tmp_path / "native_bundle"
    shutil.copytree(NATIVE_BUNDLE, bundle)
    native = bundle / "native_dlt.yaml"
    native.write_text(native.read_text().replace("    with:\n", "    outlets: []\n    with:\n"))

    bag = load_native_dagbag(bundle, monkeypatch)

    assert "'outlets' not yet implemented" in bag.import_errors["native_dlt.yaml"]

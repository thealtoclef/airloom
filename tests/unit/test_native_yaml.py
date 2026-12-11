"""DltResourceOperator keeps its constructor-derived outlets in native YAML Dags."""

from __future__ import annotations

from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag

from tests._helpers import copy_bundle, load_dagbag


@pytest.mark.parametrize(
    ("dag_id", "task_id", "uris"),
    [
        ("native__dlt_orders", "orders", ["duckdb://warehouse/demo/orders"]),
        ("dlt__demo", "user_details", ["duckdb://warehouse/demo/user_details"]),
    ],
)
def test_outlets_survive_serialization_round_trip(dagbag: DagBag, dag_id, task_id, uris) -> None:
    from airflow.serialization.serialized_objects import DagSerialization

    restored = DagSerialization.from_dict(DagSerialization.to_dict(dagbag.dags[dag_id]))
    assert sorted(o.uri for o in restored.get_task(task_id).outlets) == uris


def test_native_yaml_rejects_explicit_outlets(tmp_path: Path) -> None:
    """Native YAML can't declare outlets, which is why the operator derives them itself."""

    bundle = copy_bundle(tmp_path)
    native = bundle / "dags/demo/native_dlt.yaml"
    native.write_text(native.read_text().replace("    with:\n", "    outlets: []\n    with:\n"))

    bag = load_dagbag(bundle)
    assert "'outlets' not yet implemented" in bag.import_errors["dags/demo/native_dlt.yaml"]

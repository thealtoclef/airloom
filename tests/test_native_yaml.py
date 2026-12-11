"""DltResourceOperator keeps its constructor-derived outlets in native YAML Dags."""

from __future__ import annotations

import pytest

from tests.conftest import BUNDLE
from tests.helpers import load_dagbag


@pytest.fixture(scope="module")
def dagbag():
    return load_dagbag(BUNDLE)


@pytest.mark.parametrize(
    ("dag_id", "task_id", "uris"),
    [
        ("native__dlt_orders", "orders", ["duckdb://local/demo/orders"]),
        ("dlt__demo", "users", ["duckdb://local/demo/user_details", "duckdb://local/demo/users"]),
    ],
)
def test_outlets_survive_serialization_round_trip(dagbag, dag_id, task_id, uris):
    from airflow.serialization.serialized_objects import DagSerialization

    restored = DagSerialization.from_dict(DagSerialization.to_dict(dagbag.dags[dag_id]))
    assert sorted(o.uri for o in restored.get_task(task_id).outlets) == uris


def test_native_yaml_rejects_explicit_outlets(tmp_path):
    """Native YAML can't declare outlets, which is why the operator derives them itself."""
    import shutil

    bundle = tmp_path / "bundle"
    shutil.copytree(BUNDLE, bundle)
    native = bundle / "dags/demo/native_dlt.yaml"
    native.write_text(native.read_text().replace("    with:\n", "    outlets: []\n    with:\n"))

    bag = load_dagbag(bundle)
    assert "'outlets' not yet implemented" in bag.import_errors["dags/demo/native_dlt.yaml"]

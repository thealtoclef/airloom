from __future__ import annotations

from pathlib import Path


def load_dagbag(bundle: Path):
    from airflow.dag_processing.dagbag import DagBag
    from airflow.sdk.importers.base import reset_importer_registry

    reset_importer_registry()
    return DagBag(dag_folder=bundle, bundle_path=bundle, bundle_name="airloom-test")

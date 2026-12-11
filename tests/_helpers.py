"""Helpers shared by the unit and integration tiers."""

from __future__ import annotations

import shutil
from pathlib import Path

from airflow.dag_processing.dagbag import DagBag

from tests.conftest import BUNDLE


def load_dagbag(bundle: Path) -> DagBag:
    from airflow.sdk.importers.base import reset_importer_registry

    reset_importer_registry()
    return DagBag(dag_folder=bundle, bundle_path=bundle, bundle_name="airloom-test")


def copy_bundle(tmp_path: Path) -> Path:
    bundle = tmp_path / "bundle"
    shutil.copytree(BUNDLE, bundle)
    return bundle


def rewrite(path: Path, *, old: str, new: str) -> None:
    """Replace text that must be present, so a fixture change cannot turn a test into a no-op."""
    text = path.read_text()
    assert old in text, f"{old!r} not in {path}"
    path.write_text(text.replace(old, new))

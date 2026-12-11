"""Reading relations from a dbt manifest, finding a model by name and deriving a relation's asset URI."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from airloom.errors import AirloomError
from airloom.kinds.reverse_etl import find_model
from airloom.manifest import DbtRelation, derive_relation_asset_uri, load_relations


def build_node(*, name: str, package: str = "demo", database: str | None = "warehouse") -> dict[str, Any]:
    return {
        "resource_type": "model",
        "name": name,
        "database": database,
        "schema": "marts",
        "alias": name,
        "config": {"materialized": "table"},
        "relation_name": f'"{database}"."marts"."{name}"' if database else f'"marts"."{name}"',
        "package_name": package,
    }


def write_manifest(tmp_path: Path, nodes: dict[str, dict[str, Any]]) -> Path:
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps({"nodes": nodes}), encoding="utf-8")
    return path


def test_only_relations_are_read(tmp_path: Path) -> None:
    test_node = {**build_node(name="not_null_users_id"), "resource_type": "test"}
    path = write_manifest(tmp_path, {"model.demo.users": build_node(name="users"), "test.demo.x": test_node})

    relations = load_relations(manifest_path=path, referenced_from=tmp_path / "spec.yaml", key=("manifest",))

    assert list(relations) == ["model.demo.users"]
    assert relations["model.demo.users"].relation_name == '"warehouse"."marts"."users"'


def test_an_unreadable_manifest_names_it(tmp_path: Path) -> None:
    path = write_manifest(tmp_path, {"model.demo.users": {"resource_type": "model"}})

    with pytest.raises(AirloomError, match="Cannot read the dbt manifest manifest.json: KeyError"):
        load_relations(manifest_path=path, referenced_from=tmp_path / "spec.yaml", key=("manifest",))


def test_a_model_name_in_two_packages_is_ambiguous(tmp_path: Path) -> None:
    path = write_manifest(
        tmp_path,
        {
            "model.demo.users": build_node(name="users"),
            "model.shared.users": build_node(name="users", package="shared"),
        },
    )
    relations = load_relations(manifest_path=path, referenced_from=tmp_path / "spec.yaml", key=("manifest",))

    with pytest.raises(AirloomError, match=r"ambiguous in the manifest: \['model.demo.users', 'model.shared.users'\]"):
        find_model(relations=relations, name="users", path=tmp_path / "spec.yaml")


def test_a_relation_without_a_database_cannot_fill_database(tmp_path: Path) -> None:
    relation = DbtRelation(
        unique_id="model.demo.users",
        resource_type="model",
        name="users",
        database=None,
        schema="marts",
        alias="users",
        materialized="table",
        relation_name='"marts"."users"',
    )

    assert (
        derive_relation_asset_uri(
            template="sqlite://local/{dataset}/{table}", relation=relation, referenced_from=tmp_path, key=()
        )
        == "sqlite://local/marts/users"
    )
    with pytest.raises(AirloomError, match="has no database in the manifest"):
        derive_relation_asset_uri(
            template="sqlite://{database}/{dataset}/{table}", relation=relation, referenced_from=tmp_path, key=()
        )

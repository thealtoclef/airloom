"""The `airloom` command line."""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

from typer.testing import CliRunner

from airloom.cli import app
from tests._helpers import copy_bundle, rewrite
from tests.conftest import BUNDLE

runner = CliRunner()


def validate(bundle):
    return runner.invoke(app, ["validate", str(bundle), "--project-file", "airloom.yaml", "--environment", "dev"])


def test_validate_passes_a_valid_bundle() -> None:
    result = validate(BUNDLE)
    assert result.exit_code == 0, result.output
    assert result.stdout.endswith("3 DAGs, 0 import errors\n")


def test_validate_reports_positioned_errors_and_fails(tmp_path: Path) -> None:
    bundle = copy_bundle(tmp_path)
    spec = bundle / "dags/demo/dlt__demo.airloom.yaml"
    spec.write_text(spec.read_text().replace("bootstrap: users", "bootstrap: nope"))

    result = validate(bundle)

    assert result.exit_code == 1
    assert f"{spec}:17:12: Bootstrap table 'nope' is not declared in tables" in result.stderr
    assert result.stdout.endswith("2 DAGs, 1 import errors\n")


def test_validate_needs_both_importer_kwargs() -> None:
    result = runner.invoke(app, ["validate", str(BUNDLE), "--environment", "dev"])
    assert result.exit_code == 2
    assert "--project-file" in result.output


def test_schema_writes_one_schema_per_file_type(tmp_path: Path) -> None:
    result = runner.invoke(app, ["schema", str(tmp_path)])
    assert result.exit_code == 0, result.output

    assert sorted(p.name for p in tmp_path.iterdir()) == [
        "airloom.schema.json",
        "spec.schema.json",
    ]
    spec = json.loads((tmp_path / "spec.schema.json").read_text())
    assert sorted(spec["discriminator"]["mapping"]) == ["dbt", "dlt", "reverse_etl"]
    project = json.loads((tmp_path / "airloom.schema.json").read_text())
    assert project["additionalProperties"] is False
    assert project["$defs"]["DefaultsSet"]["additionalProperties"] is False


def committed_bundle(tmp_path):
    """A git repo holding the fixture bundle under `bundle/`, committed once."""
    repo = tmp_path / "repo"
    shutil.copytree(BUNDLE, repo / "bundle")
    for args in (
        ["init", "-q"],
        ["add", "."],
        ["-c", "user.name=test", "-c", "user.email=test@example.com", "commit", "-q", "-m", "base"],
    ):
        subprocess.run(["git", *args], cwd=repo, check=True)
    return repo / "bundle"


def plan(bundle):
    arguments = ["plan", str(bundle), "--base", "HEAD", "--project-file", "airloom.yaml", "--environment", "dev"]
    return runner.invoke(app, arguments)


def test_plan_shows_what_a_shared_file_changes(tmp_path: Path) -> None:
    bundle = committed_bundle(tmp_path)
    rewrite(bundle / "airloom.yaml", old="retries: 2", new="retries: 5")

    result = plan(bundle)

    assert result.exit_code == 0, result.output
    assert "- Changed: `dlt__demo`\n- Changed: `reverse_etl__demo`\n- Unchanged: 1" in result.stdout
    # each DAG's default_args and each of its tasks: three tables and two models
    assert result.stdout.count('-      "retries": 2,') + result.stdout.count('-        "retries": 2,') == 7
    assert result.stdout.count('+      "retries": 5,') + result.stdout.count('+        "retries": 5,') == 7


def test_plan_lists_added_and_removed_dags(tmp_path: Path) -> None:
    bundle = committed_bundle(tmp_path)
    spec = bundle / "dags/demo/dlt__demo.airloom.yaml"
    spec.rename(spec.with_name("dlt__shop.airloom.yaml"))
    renamed = spec.with_name("dlt__shop.airloom.yaml")
    renamed.write_text(renamed.read_text().replace("dag_id: dlt__demo", "dag_id: dlt__shop"))

    result = plan(bundle)

    assert result.exit_code == 0, result.output
    assert "- Added: `dlt__shop`\n- Removed: `dlt__demo`\n- Unchanged: 2" in result.stdout


def test_plan_fails_on_import_errors_in_the_working_tree(tmp_path: Path) -> None:
    bundle = committed_bundle(tmp_path)
    spec = bundle / "dags/demo/dlt__demo.airloom.yaml"
    spec.write_text(spec.read_text().replace("bootstrap: users", "bootstrap: nope"))

    result = plan(bundle)

    assert result.exit_code == 1
    assert "### Import errors" in result.stdout
    assert "Bootstrap table 'nope'" in result.stdout

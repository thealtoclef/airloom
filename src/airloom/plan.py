"""Compare the serialized DAGs of a bundle at a git ref with those in the working tree."""

from __future__ import annotations

import difflib
import io
import json
import subprocess
import tarfile
from pathlib import Path
from typing import Any

# fields that depend on where the bundle sits on disk, not on what the DAG is
HOST_FIELDS = ("fileloc", "_processor_dags_folder")


def extract_bundle_at(*, bundle: Path, ref: str, into: Path) -> Path:
    """Write the bundle's files at `ref` into `into` with `git archive`; return the bundle's path there."""
    root = Path(git("rev-parse", "--show-toplevel", cwd=bundle).decode().strip())
    relative = bundle.resolve().relative_to(root.resolve())
    archive = git("archive", "--format=tar", ref, "--", relative.as_posix() or ".", cwd=root)
    with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
        tar.extractall(into, filter="data")
    return into / relative


def git(*args: str, cwd: Path) -> bytes:
    result = subprocess.run(["git", *args], cwd=cwd, capture_output=True, check=False)
    if result.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {result.stderr.decode().strip()}")
    return result.stdout


def serialize_dags(dags: dict[str, Any]) -> dict[str, str]:
    from airflow.serialization.serialized_objects import DagSerialization

    serialized = {}
    for dag_id, dag in sorted(dags.items()):
        data = DagSerialization.to_dict(dag)["dag"]
        for field in HOST_FIELDS:
            data.pop(field, None)
        serialized[dag_id] = json.dumps(data, indent=2, sort_keys=True)
    return serialized


def render_plan(*, base: dict[str, str], head: dict[str, str], head_errors: list[str], title: str) -> str:
    added = sorted(set(head) - set(base))
    removed = sorted(set(base) - set(head))
    changed = sorted(dag_id for dag_id in set(base) & set(head) if base[dag_id] != head[dag_id])
    unchanged = len(set(base) & set(head)) - len(changed)

    lines = [f"## {title}", ""]
    lines += [f"- Added: `{dag_id}`" for dag_id in added]
    lines += [f"- Removed: `{dag_id}`" for dag_id in removed]
    lines += [f"- Changed: `{dag_id}`" for dag_id in changed]
    lines.append(f"- Unchanged: {unchanged}")
    for dag_id in changed:
        diff = difflib.unified_diff(
            base[dag_id].splitlines(), head[dag_id].splitlines(), "base", "working tree", lineterm=""
        )
        lines += ["", f"<details><summary><code>{dag_id}</code></summary>", "", "```diff", *diff, "```", "</details>"]
    if head_errors:
        lines += ["", "### Import errors", "", "```", *head_errors, "```"]
    return "\n".join(lines)

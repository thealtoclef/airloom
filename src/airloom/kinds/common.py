"""Shared helpers for building DAGs from specs."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from typing import Any

from airloom.project import Project
from airloom.spec import DagSpecBase


def build_default_args(*, spec: DagSpecBase, project: Project, path: Path) -> dict[str, Any]:
    default_args: dict[str, Any] = {"owner": spec.owner}
    if spec.defaults is None:
        return default_args
    defaults = project.load_defaults(spec.defaults, referenced_from=path)
    if defaults.retries is not None:
        default_args["retries"] = defaults.retries
    if defaults.retry_delay_seconds is not None:
        default_args["retry_delay"] = timedelta(seconds=defaults.retry_delay_seconds)
    if defaults.pool is not None:
        default_args["pool"] = defaults.pool
    if defaults.on_failure_callback is not None:
        default_args["on_failure_callback"] = project.resolve_callable(
            defaults.on_failure_callback, referenced_from=path
        )
    return default_args


def build_tags(*, spec: DagSpecBase, project: Project, path: Path) -> list[str]:
    tags = list(spec.tags)
    if spec.defaults is not None:
        tags.extend(project.load_defaults(spec.defaults, referenced_from=path).tags)
    return sorted(set(tags))

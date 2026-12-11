"""Shared helpers for building DAGs from specs."""

from __future__ import annotations

import inspect
from datetime import timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from airflow.sdk import Asset, AssetOrTimeSchedule, BaseOperator, CronTriggerTimetable
from croniter import croniter

from airloom.errors import AirloomError
from airloom.project import Project
from airloom.spec import DagSpecBase

# arguments airloom derives from the spec, or that would detach a task from its DAG
RESERVED_TASK_ARGS = frozenset({"task_id", "owner", "outlets", "inlets", "params", "dag", "task_group"})


def build_default_args(*, spec: DagSpecBase, project: Project, path: Path) -> dict[str, Any]:
    default_args: dict[str, Any] = {"owner": spec.owner}
    if spec.defaults is None:
        return default_args
    defaults = project.load_defaults(spec.defaults, referenced_from=path)
    defaults_path = project.defaults_path(spec.defaults, referenced_from=path)
    parameters = inspect.signature(BaseOperator.__init__).parameters
    for name, value in defaults.default_args.items():
        if name in RESERVED_TASK_ARGS:
            raise AirloomError(
                path=defaults_path, message=f"default_args {name!r} is set by airloom", key=("default_args", name)
            )
        parameter = parameters.get(name)
        if parameter is None or parameter.kind is not inspect.Parameter.KEYWORD_ONLY:
            raise AirloomError(
                path=defaults_path,
                message=f"default_args {name!r} is not an argument of Airflow's BaseOperator",
                key=("default_args", name),
            )
        annotation = str(parameter.annotation)
        if "Callback" in annotation:
            aliases = [value] if isinstance(value, str) else value
            default_args[name] = [
                project.resolve_callable(alias, referenced_from=defaults_path, key=("default_args", name))
                for alias in aliases
            ]
        elif "timedelta" in annotation:
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise AirloomError(
                    path=defaults_path,
                    message=f"default_args {name!r} is a duration in seconds",
                    key=("default_args", name),
                )
            default_args[name] = timedelta(seconds=value)
        else:
            default_args[name] = value
    return default_args


def build_tags(*, spec: DagSpecBase, project: Project, path: Path) -> list[str]:
    tags = list(spec.tags)
    if spec.defaults is not None:
        tags.extend(project.load_defaults(spec.defaults, referenced_from=path).tags)
    return sorted(set(tags))


def build_schedule(*, spec: DagSpecBase, path: Path) -> Any:
    schedule = spec.schedule
    if schedule is None:
        return None
    assets = [Asset(uri) for uri in schedule.assets]
    if schedule.cron is None or schedule.timezone is None:
        return assets
    try:
        ZoneInfo(schedule.timezone)
    except (ZoneInfoNotFoundError, ValueError) as exc:
        raise AirloomError(
            path=path, message=f"Unknown timezone {schedule.timezone!r}", key=("schedule", "timezone")
        ) from exc
    # the same check Airflow applies to a cron timetable, which the SDK class does not run at build time
    if not croniter.is_valid(schedule.cron):
        raise AirloomError(path=path, message=f"Invalid cron {schedule.cron!r}", key=("schedule", "cron"))
    timetable = CronTriggerTimetable(schedule.cron, timezone=schedule.timezone)
    if not assets:
        return timetable
    return AssetOrTimeSchedule(timetable=timetable, assets=assets)

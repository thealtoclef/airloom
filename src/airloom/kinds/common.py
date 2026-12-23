"""Shared helpers for building DAGs from specs."""

from __future__ import annotations

import inspect
from collections.abc import Mapping
from datetime import timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from airflow.sdk import DAG, Asset, AssetOrTimeSchedule, BaseOperator, CronTriggerTimetable, Param
from airflow.sdk.definitions._internal.types import NOTSET
from airflow.sdk.definitions.param import ParamsDict
from airflow.sdk.exceptions import AirflowTimetableInvalid, ParamValidationError
from pydantic import ValidationError

from airloom.assets import Location
from airloom.errors import AirloomError, Key
from airloom.project import Project, resolve_inside
from airloom.spec import RESERVED_TASK_ARGS, DagSpecBase, DefaultsSet, DestinationSpec

# defaults set sections that configure one engine, each used only by the kinds that run it
ENGINE_SECTIONS = ("dlt_config", "cosmos")


def load_spec_defaults(
    *, spec: DagSpecBase, kind: str, uses: frozenset[str], project: Project, path: Path
) -> DefaultsSet:
    """The spec's defaults set, or an empty one; a section the kind does not use is an error."""
    if spec.defaults is None:
        return DefaultsSet()
    defaults = project.load_defaults(spec.defaults, referenced_from=path)
    for section in ENGINE_SECTIONS:
        if section not in uses and getattr(defaults, section):
            raise AirloomError(
                path=path,
                message=f"Defaults set {spec.defaults!r} has {section}, which kind: {kind} does not use",
                key=("defaults",),
            )
    return defaults


def resolve_relation_destination(
    *, project: Project, name: str, path: Path, key: Key
) -> tuple[DestinationSpec, Location]:
    """A destination connection that holds relations, which dbt builds in or a load reads from, and where."""
    destination, location = project.resolve_destination(name, referenced_from=path, key=key)
    if location is None or location.relations is None:
        raise AirloomError(
            path=path,
            message=f"Connection {name!r} is a {destination.type} destination, which holds no relations",
            key=key,
        )
    return destination, location


def find_bundle_file(*, project: Project, relpath: str, key: Key, label: str, path: Path) -> Path:
    target = resolve_inside(root=project.root, relpath=relpath, referenced_from=path, key=key)
    if not target.is_file():
        raise AirloomError(path=path, message=f"{label} {relpath!r} does not exist in the bundle", key=key)
    return target


def merge_disjoint(
    *, spec: DagSpecBase, field: str, spec_values: Mapping[str, Any], defaults_values: Mapping[str, Any], path: Path
) -> dict[str, Any]:
    """Combine a map from the spec with the same map from its defaults set; a key in both is an error."""
    if both := sorted(set(spec_values) & set(defaults_values)):
        raise AirloomError(
            path=path,
            message=f"{field} keys {both} are set in both the spec and defaults set {spec.defaults!r}",
            key=(field, both[0]),
        )
    return {**defaults_values, **spec_values}


def build_params(*, spec: DagSpecBase, own: Mapping[str, Param], path: Path) -> ParamsDict:
    params = dict(own)
    for name, arguments in spec.params.items():
        if name in own:
            raise AirloomError(path=path, message=f"Param {name!r} is set by airloom", key=("params", name))
        schema = dict(arguments)
        default = schema.pop("default", NOTSET)
        param = Param(default, description=schema.pop("description", None), schema=schema)
        if default is NOTSET and spec.schedule is not None:
            raise AirloomError(
                path=path,
                message=f"Param {name!r} has no default, which only an unscheduled DAG allows",
                key=("params", name),
            )
        if default is not NOTSET:
            try:
                param.resolve()
            except ParamValidationError as exc:
                raise AirloomError(
                    path=path, message=f"Param {name!r} has an invalid default: {exc}", key=("params", name)
                ) from exc
        params[name] = param
    return ParamsDict(params)


def build_executor_config(*, value: Any, path: Path, key: Key) -> dict[str, Any]:
    """Convert YAML pod data to the pod object Airflow's Kubernetes executor accepts."""
    if not isinstance(value, dict):
        raise AirloomError(path=path, message="executor_config must be a mapping", key=key)
    if "pod_override" not in value:
        return value

    key = (*key, "pod_override")
    override = value["pod_override"]
    if not isinstance(override, dict):
        raise AirloomError(path=path, message="Pod override must be a Kubernetes Pod mapping", key=key)

    try:
        from airflow.providers.cncf.kubernetes.pod_generator import PodGenerator
        from kubernetes.client.models.v1_pod import V1Pod
    except ImportError as exc:
        raise AirloomError(path=path, message="Pod override requires the Airflow Kubernetes provider", key=key) from exc

    try:
        V1Pod.model_validate(override)
    except ValidationError as exc:
        raise AirloomError.from_validation_error(path=path, error=exc, prefix=key) from exc

    try:
        pod = PodGenerator.deserialize_model_dict(override)
    except (AttributeError, TypeError, ValueError) as exc:
        raise AirloomError(path=path, message=f"Invalid Kubernetes pod override: {exc}", key=key) from exc
    return {**value, "pod_override": pod}


def resolve_callbacks(*, name: str, value: Any, project: Project, path: Path, key: Key) -> list[Any] | None:
    """Resolve a callback default's aliases, validating its shape at path/key."""
    if value is None:
        return None
    if isinstance(value, str):
        return [project.resolve_callable(value, referenced_from=path, key=key)]
    if isinstance(value, list) and all(isinstance(alias, str) for alias in value):
        return [
            project.resolve_callable(alias, referenced_from=path, key=(*key, index))
            for index, alias in enumerate(value)
        ]
    raise AirloomError(
        path=path,
        message=f"default_args {name!r} must be a callable alias or a list of aliases",
        key=key,
    )


def apply_default_args(
    *, target: dict[str, Any], values: Mapping[str, Any], project: Project, path: Path, key: Key
) -> None:
    """Apply BaseOperator default_args values to target, validating them at path/key."""
    parameters = inspect.signature(BaseOperator.__init__).parameters
    for name, value in values.items():
        if name in RESERVED_TASK_ARGS:
            raise AirloomError(path=path, message=f"default_args {name!r} is set by airloom", key=(*key, name))
        parameter = parameters.get(name)
        if parameter is None or parameter.kind is not inspect.Parameter.KEYWORD_ONLY:
            raise AirloomError(
                path=path,
                message=f"default_args {name!r} is not an argument of Airflow's BaseOperator",
                key=(*key, name),
            )
        annotation = str(parameter.annotation)
        if "Callback" in annotation:
            target[name] = resolve_callbacks(name=name, value=value, project=project, path=path, key=(*key, name))
        elif "timedelta" in annotation:
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise AirloomError(
                    path=path,
                    message=f"default_args {name!r} is a duration in seconds",
                    key=(*key, name),
                )
            try:
                target[name] = timedelta(seconds=value)
            except (OverflowError, ValueError) as exc:
                raise AirloomError(
                    path=path,
                    message=f"default_args {name!r} is not a representable duration",
                    key=(*key, name),
                ) from exc
        elif name == "executor_config":
            target[name] = build_executor_config(value=value, path=path, key=(*key, name))
        else:
            target[name] = value


def build_default_args(*, spec: DagSpecBase, project: Project, path: Path) -> dict[str, Any]:
    default_args: dict[str, Any] = {"owner": spec.owner}
    defaults_name = spec.defaults
    defaults = project.load_defaults(defaults_name, referenced_from=path) if defaults_name is not None else None
    if defaults is not None:
        assert defaults_name is not None
        # a problem with a value of the defaults set is reported at it, in the project file
        apply_default_args(
            target=default_args,
            values=defaults.default_args,
            project=project,
            path=project.path,
            key=("defaults", defaults_name, "default_args"),
        )
    if spec.default_args:
        apply_default_args(
            target=default_args,
            values=spec.default_args,
            project=project,
            path=path,
            key=("default_args",),
        )
    if "executor_config" in spec.model_fields_set:
        if "executor_config" in spec.default_args:
            raise AirloomError(
                path=path,
                message="executor_config is set in both the spec and its default_args",
                key=("executor_config",),
            )
        default_args["executor_config"] = build_executor_config(
            value=spec.executor_config, path=path, key=("executor_config",)
        )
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
    timetable = CronTriggerTimetable(schedule.cron, timezone=schedule.timezone)
    # airflow validates a timetable when it bags the DAG; validating here puts the error on the cron's line
    try:
        timetable.validate()
    except AirflowTimetableInvalid as exc:
        raise AirloomError(
            path=path, message=f"Invalid cron {schedule.cron!r}: {exc}", key=("schedule", "cron")
        ) from exc
    if not assets:
        return timetable
    return AssetOrTimeSchedule(timetable=timetable, assets=assets)


def create_dag(
    *, spec: DagSpecBase, own_params: Mapping[str, Param], render_native: bool, project: Project, path: Path
) -> DAG:
    """The DAG of a spec, with what every kind shares: schedule, tags, defaults and params."""
    return DAG(
        dag_id=spec.dag_id,
        schedule=build_schedule(spec=spec, path=path),
        description=spec.description,
        tags=build_tags(spec=spec, project=project, path=path),
        default_args=build_default_args(spec=spec, project=project, path=path),
        params=build_params(spec=spec, own=own_params, path=path),
        render_template_as_native_obj=render_native,
    )

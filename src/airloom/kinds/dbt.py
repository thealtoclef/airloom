"""`kind: dbt`: a Cosmos DbtTaskGroup rendered from a manifest pinned in the bundle, one asset per relation."""

from __future__ import annotations

import inspect
from enum import Enum
from pathlib import Path
from typing import Any, TypeVar

from airflow.sdk import DAG, Asset, BaseOperator, Param
from airflow.sdk.definitions.taskgroup import TaskGroup

from airloom.errors import AirloomError
from airloom.kinds.common import (
    create_dag,
    find_bundle_file,
    load_spec_defaults,
    merge_disjoint,
    resolve_relation_destination,
)
from airloom.manifest import load_relations
from airloom.project import Project
from airloom.spec import CosmosDefaults, DbtSpec

E = TypeVar("E", bound=Enum)


def parse_choice(*, choices: type[E], value: str, path: Path, key: tuple[str, ...]) -> E:
    try:
        return choices(value)
    except ValueError as exc:
        raise AirloomError(
            path=path, message=f"{key[-1]} {value!r} is not one of {[c.value for c in choices]}", key=key
        ) from exc


def accepted_arguments(operator_class: type) -> set[str]:
    """Every keyword an operator class or one of its bases names in its constructor."""
    names: set[str] = set()
    for klass in operator_class.__mro__:
        if "__init__" in klass.__dict__:
            parameters = inspect.signature(klass.__dict__["__init__"]).parameters.values()
            names |= {p.name for p in parameters if p.kind in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)}
    return names


def last_tasks(task_or_group: BaseOperator | TaskGroup) -> list[BaseOperator]:
    """The tasks after which a dbt node is done: its tests when they run after it, otherwise its own task."""
    if isinstance(task_or_group, TaskGroup):
        return list(task_or_group.get_leaves())
    return [task_or_group]


def build_dbt_dag(*, spec: DbtSpec, project: Project, path: Path) -> DAG:
    try:
        from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
        from cosmos.constants import ExecutionMode, LoadMode, TestBehavior, TestIndirectSelection
    except ImportError as exc:
        raise AirloomError(path=path, message="kind: dbt needs the 'airloom[dbt]' extra (astronomer-cosmos)") from exc

    defaults = load_spec_defaults(spec=spec, kind="dbt", uses=frozenset({"cosmos"}), project=project, path=path)
    cosmos = defaults.cosmos or CosmosDefaults()
    manifest_path = find_bundle_file(
        project=project, relpath=spec.manifest, key=("manifest",), label="Manifest", path=path
    )
    profiles_path = find_bundle_file(
        project=project, relpath=spec.profiles_yml, key=("profiles_yml",), label="Profiles file", path=path
    )
    relations = load_relations(manifest_path=manifest_path, referenced_from=path, key=("manifest",))
    _, location = resolve_relation_destination(project=project, name=spec.connection, path=path, key=("connection",))

    operator_args = merge_disjoint(
        spec=spec,
        field="operator_args",
        spec_values=spec.operator_args,
        defaults_values=cosmos.operator_args,
        path=path,
    )

    execution: dict[str, Any] = {}
    if spec.execution_mode is not None and cosmos.execution_mode is not None:
        raise AirloomError(
            path=path,
            message=f"execution_mode is set in both the spec and defaults set {spec.defaults!r}",
            key=("execution_mode",),
        )
    if spec.execution_mode is not None:
        execution["execution_mode"] = parse_choice(
            choices=ExecutionMode, value=spec.execution_mode, path=path, key=("execution_mode",)
        )
    if spec.defaults is not None and cosmos.execution_mode is not None:
        execution["execution_mode"] = parse_choice(
            choices=ExecutionMode,
            value=cosmos.execution_mode,
            path=project.path,
            key=("defaults", spec.defaults, "cosmos", "execution_mode"),
        )
    if spec.test_indirect_selection is not None:
        execution["test_indirect_selection"] = parse_choice(
            choices=TestIndirectSelection,
            value=spec.test_indirect_selection,
            path=path,
            key=("test_indirect_selection",),
        )
    render: dict[str, Any] = {}
    if spec.test_behavior is not None:
        render["test_behavior"] = parse_choice(
            choices=TestBehavior, value=spec.test_behavior, path=path, key=("test_behavior",)
        )
    group_args: dict[str, Any] = {}
    if spec.on_warning_callback is not None:
        group_args["on_warning_callback"] = project.resolve_callable(
            spec.on_warning_callback, referenced_from=path, key=("on_warning_callback",)
        )

    own_params = {
        "full_refresh": Param(
            False, type="boolean", description="Rebuild incremental models and seeds from scratch: dbt --full-refresh"
        )
    }
    # cosmos and kubernetes template strings that must stay strings (env, flags); cosmos reads a rendered
    # "False" as false
    with create_dag(spec=spec, own_params=own_params, render_native=False, project=project, path=path) as dag:
        group = DbtTaskGroup(
            group_id=spec.project_name,
            project_config=ProjectConfig(
                manifest_path=manifest_path, project_name=spec.project_name, dbt_vars=spec.dbt_vars
            ),
            profile_config=ProfileConfig(
                profile_name=spec.profile, target_name=spec.target, profiles_yml_filepath=profiles_path
            ),
            # the dbt project dir lives in the worker or dbt image, not in the bundle; an explicit executable
            # saves one shutil.which, though cosmos 1.16 still calls it once while validating
            execution_config=ExecutionConfig(
                dbt_project_path=spec.project_dir, dbt_executable_path=spec.dbt_executable, **execution
            ),
            render_config=RenderConfig(
                load_method=LoadMode.DBT_MANIFEST, select=spec.select, exclude=spec.exclude, **render
            ),
            operator_args={
                **operator_args,
                "full_refresh": "{{ params.full_refresh }}",
                "emit_datasets": False,
            },
            **group_args,
        )
        # cosmos passes operator_args to every task and drops what a class does not take, so a misspelt
        # argument would be ignored silently
        accepted = set().union(*(accepted_arguments(type(task)) for task in dag.tasks))
        if unknown := sorted(set(operator_args) - accepted):
            message = f"operator_args {unknown} are not arguments of any task Cosmos renders"
            if spec.defaults is not None and unknown[0] in cosmos.operator_args:
                raise AirloomError(
                    path=project.path,
                    message=message,
                    key=("defaults", spec.defaults, "cosmos", "operator_args", unknown[0]),
                )
            raise AirloomError(path=path, message=message, key=("operator_args", unknown[0]))
        for unique_id, task_or_group in group.tasks_map.items():
            relation = relations.get(unique_id)
            if relation is None or relation.is_ephemeral:
                continue
            for task in last_tasks(task_or_group):
                task.outlets = [
                    *task.outlets,
                    Asset(
                        location.relation_uri(database=relation.database, schema=relation.schema, table=relation.alias)
                    ),
                ]
    return dag

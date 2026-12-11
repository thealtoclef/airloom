"""`kind: dbt`: a Cosmos DbtTaskGroup rendered from a manifest pinned in the bundle."""

from __future__ import annotations

from pathlib import Path

from airflow.sdk import DAG, Asset

from airloom.errors import AirloomError
from airloom.kinds.common import build_default_args, build_tags
from airloom.project import Project, resolve_inside
from airloom.spec import DbtSpec


def build_dbt_dag(*, spec: DbtSpec, project: Project, path: Path) -> DAG:
    try:
        from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
        from cosmos.constants import ExecutionMode, LoadMode
    except ImportError as exc:
        raise AirloomError(path=path, message="kind: dbt needs the 'airloom[dbt]' extra (astronomer-cosmos)") from exc

    manifest_path = resolve_inside(root=project.root, relpath=spec.manifest, referenced_from=path)
    if not manifest_path.is_file():
        raise AirloomError(path=path, message=f"Manifest {spec.manifest!r} does not exist in the bundle")

    profiles_path = resolve_inside(root=project.root, relpath=spec.profiles_yml, referenced_from=path)
    if not profiles_path.is_file():
        raise AirloomError(path=path, message=f"Profiles file {spec.profiles_yml!r} does not exist in the bundle")

    with DAG(
        dag_id=spec.dag_id,
        schedule=[Asset(uri) for uri in spec.schedule_on] or None,
        description=spec.description,
        tags=build_tags(spec=spec, project=project, path=path),
        default_args=build_default_args(spec=spec, project=project, path=path),
    ) as dag:
        DbtTaskGroup(
            group_id=spec.project_name,
            project_config=ProjectConfig(
                manifest_path=manifest_path,
                project_name=spec.project_name,
            ),
            profile_config=ProfileConfig(
                profile_name=spec.profile,
                target_name=spec.target,
                profiles_yml_filepath=profiles_path,
            ),
            # the dbt project dir lives in the worker image, not in the bundle; an explicit executable
            # saves one shutil.which, though cosmos 1.16 still calls it once while validating
            execution_config=ExecutionConfig(
                execution_mode=ExecutionMode.LOCAL,
                dbt_project_path=spec.project_dir,
                dbt_executable_path=spec.dbt_executable,
            ),
            render_config=RenderConfig(load_method=LoadMode.DBT_MANIFEST),
        )
    return dag

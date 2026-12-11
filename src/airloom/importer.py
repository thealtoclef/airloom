"""Airflow Dag importer for `*.airloom.yaml` specs (AIP-85, Airflow 3.4)."""

from __future__ import annotations

import traceback
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING

from airflow.sdk.importers.base import (
    AbstractDagImporter,
    DagDefinition,
    DagImportError,
    DagImportResult,
    DagSourceCode,
    FilesystemDagDefinition,
    find_file_dag_definitions,
)

from airloom.build import build_dag
from airloom.errors import AirloomError
from airloom.positions import render_error
from airloom.project import Project

if TYPE_CHECKING:
    from airflow.dag_processing.bundles.base import BaseDagBundle

SPEC_SUFFIX = ".airloom.yaml"


class AirloomDagDefinition(FilesystemDagDefinition):
    """
    A spec file. Reports the full `.airloom.yaml` suffix.

    Airflow routes by `Path.suffix`, which is only `.yaml`; reporting the double suffix keeps
    the registry from handing these files to `YamlDagImporter` when both are configured.
    """

    @property
    def suffix(self) -> str:
        return SPEC_SUFFIX


def is_spec_file(path: Path | str) -> bool:
    return str(path).lower().endswith(SPEC_SUFFIX)


class AirloomDagImporter(AbstractDagImporter[AirloomDagDefinition]):
    """Configured in `dag_importer_configs` with both kwargs; a missing one fails when Airflow loads it."""

    def __init__(self, *, project_file: str, environment: str) -> None:
        self.supported_extensions = [SPEC_SUFFIX]
        self.project_file = project_file
        self.environment = environment

    def can_handle(self, definition: DagDefinition | str | Path) -> bool:
        if isinstance(definition, FilesystemDagDefinition):
            return is_spec_file(definition.path)
        return isinstance(definition, (str, Path)) and is_spec_file(definition)

    def list_dag_definitions(
        self, bundle: BaseDagBundle, *, safe_mode: bool = True
    ) -> Iterator[AirloomDagDefinition | DagImportError]:
        for definition in find_file_dag_definitions(Path(bundle.path), [".yaml"]):
            if is_spec_file(definition.path):
                yield AirloomDagDefinition(path=definition.path)

    def import_definition(self, definition: AirloomDagDefinition, bundle: BaseDagBundle) -> DagImportResult:
        result = DagImportResult(definition=definition)
        ref = repr(definition)
        try:
            project = Project.load(root=Path(bundle.path), project_file=self.project_file, environment=self.environment)
            result.dags.append(build_dag(spec_path=definition.path, project=project))
        except AirloomError as exc:
            error_type = "import" if Path(exc.path) == definition.path else "project"
            result.errors.append(DagImportError(source_reference=ref, message=render_error(exc), error_type=error_type))
        except Exception as exc:  # noqa: BLE001 - the importer contract is to report, never raise
            result.errors.append(
                DagImportError(
                    source_reference=ref,
                    message=f"{type(exc).__name__}: {exc}",
                    error_type="import",
                    stacktrace=traceback.format_exc(),
                )
            )
        return result

    def get_source_code(self, definition: DagDefinition, dag_id: str | None = None) -> DagSourceCode:
        return DagSourceCode(source_code=definition.read_text(encoding="utf-8"), language="yaml")

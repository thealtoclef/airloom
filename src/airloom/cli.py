"""The `airloom` command line: validate a bundle through the importer, publish the JSON Schemas."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Annotated, Any, Union

import typer
from pydantic import BaseModel, Field, TypeAdapter

app = typer.Typer(no_args_is_help=True, help="Turn YAML specs into Airflow DAGs.")


ProjectFileOption = Annotated[str, typer.Option(help="The project file, relative to the bundle.")]
EnvironmentOption = Annotated[str, typer.Option(help="The environment whose envs/<environment>.yaml to use.")]
BundleArgument = Annotated[Path, typer.Argument(help="The Dag bundle's root directory.", exists=True, file_okay=False)]


def import_bundle(*, bundle: Path, project_file: str, environment: str) -> tuple[dict[str, Any], list[str]]:
    """Import every spec in a bundle through the importer; return the DAGs by id and the import errors."""
    from airflow.dag_processing.bundles.local import LocalDagBundle
    from airflow.sdk.importers.base import DagImportError

    from airloom.importer import AirloomDagImporter

    importer = AirloomDagImporter(project_file=project_file, environment=environment)
    local_bundle = LocalDagBundle(name="airloom-cli", path=str(bundle))
    dags: dict[str, Any] = {}
    errors: list[str] = []
    for definition in importer.list_dag_definitions(local_bundle):
        if isinstance(definition, DagImportError):
            errors.append(definition.message)
            continue
        result = importer.import_definition(definition, local_bundle)
        dags.update((dag.dag_id, dag) for dag in result.dags)
        errors.extend(error.message for error in result.errors)
    return dags, errors


@app.command()
def validate(bundle: BundleArgument, project_file: ProjectFileOption, environment: EnvironmentOption) -> None:
    """Import every spec in a bundle the way the Dag processor does, and report every import error."""
    dags, errors = import_bundle(bundle=bundle, project_file=project_file, environment=environment)
    for message in errors:
        typer.echo(message, err=True)
    typer.echo(f"{len(dags)} DAGs, {len(errors)} import errors")
    if errors:
        raise typer.Exit(code=1)


@app.command()
def plan(
    bundle: BundleArgument,
    base: Annotated[str, typer.Option(help="The git ref to compare the working tree against.")],
    project_file: ProjectFileOption,
    environment: EnvironmentOption,
) -> None:
    """Print, as Markdown, how the DAGs in the working tree differ from those at a git ref."""
    from airloom.plan import extract_bundle_at, render_plan, serialize_dags

    head_dags, head_errors = import_bundle(bundle=bundle, project_file=project_file, environment=environment)
    with tempfile.TemporaryDirectory(prefix="airloom-plan-") as scratch:
        base_bundle = extract_bundle_at(bundle=bundle, ref=base, into=Path(scratch))
        base_dags, _ = import_bundle(bundle=base_bundle, project_file=project_file, environment=environment)
        typer.echo(
            render_plan(
                base=serialize_dags(base_dags),
                head=serialize_dags(head_dags),
                head_errors=head_errors,
                title=f"airloom plan: {environment}, {base} → working tree",
            )
        )
    if head_errors:
        raise typer.Exit(code=1)


@app.command()
def schema(
    directory: Annotated[Path, typer.Argument(help="Where to write the schema files.", file_okay=False)],
) -> None:
    """Write the JSON Schemas of the project file, defaults sets and specs."""
    from airloom.build import KINDS
    from airloom.spec import DefaultsSet, ProjectFile

    models: tuple[type[BaseModel], ...] = tuple(model for model, _ in KINDS.values())
    # the union of every registered kind, built at runtime so a new kind needs no change here
    specs: Any = Annotated[Union[models], Field(discriminator="kind")]  # noqa: UP007  # ty: ignore[invalid-type-form]
    schemas = {
        "airloom.schema.json": ProjectFile.model_json_schema(),
        "defaults.schema.json": DefaultsSet.model_json_schema(),
        "spec.schema.json": TypeAdapter(specs).json_schema(),
    }
    directory.mkdir(parents=True, exist_ok=True)
    for name, document in schemas.items():
        (directory / name).write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        typer.echo(directory / name)

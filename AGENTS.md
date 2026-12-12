## Project Context
- **Purpose**: Turn YAML specs into Airflow 3.4 DAGs through a native Dag importer: dlt ingestion, dlt reverse ETL and dbt (Cosmos).
- **Tech Stack**: Python 3.11+ (Airflow 3.4's floor), Airflow 3.4 (Task SDK, Dag importers, assets), pydantic, dlt, astronomer-cosmos.
- **Package Manager**: Use `uv` for all dependency and environment management.

## Commands You Can Use
- **Setup**: `uv sync --all-extras`
- **Run Tests**: `uv run pytest` (unit, fast); `uv run pytest tests/integration` (real Airflow metadata DB, dlt and dbt runs, a few minutes); `make` wraps both
- **Lint Code**: `uv run ruff check --fix`
- **Format Code**: `uv run ruff format`
- **Type Check**: `uv run ty check`

## Design Rules
- **Explicit, no fallbacks**: Every connection, callable and defaults set is referenced by name or import path in a file. No auto-discovery, no implicit defaults that change behaviour, no "try A, else B".
- **Pure builds**: Building a DAG reads only bundle files and imports referenced code. No network, Variables, Connections, DB, env vars, clock, randomness, file writes or subprocesses. All I/O happens in `execute()`. `tests/unit/test_purity.py` enforces this.
- **Deterministic**: The same files give the same serialized DAG.
- **Fail loudly**: Invalid input raises `AirloomError(path=..., message=...)` naming the file at fault. The importer turns it into an import error on that file; it never raises.
- **Airflow 3 only**: Import from `airflow.sdk`. Never `airflow.decorators`, `airflow.datasets` or Airflow 2 paths.

## Coding Standards & Patterns
- **Tests**: Typed (`-> None`, typed fixtures), one module docstring stating what is tested, shared helpers in `tests/_helpers.py`. Edit fixture copies with `rewrite()`, which fails if the text is absent.
- **Typing**: Strict type hints required. Use `from __future__ import annotations` everywhere, except in modules defining dlt resources: dlt inspects their annotations at run time.
- **Pydantic**: Spec models are strict (`extra="forbid"`, frozen). Unknown keys are errors.
- **Datetimes**: stdlib `datetime` with an explicit timezone. No pendulum.
- **Logging**: Operators log through Airflow's task logger (`self.log`).
- **Naming**: Function names are verb + object (`build_dlt_dag`, `derive_asset_uri`).
- **Keyword arguments**: Functions with two or more parameters take keyword-only parameters (`*`). Single-parameter functions stay positional.
- **`__init__.py` as re-export hub**: No logic or module-level state; re-export the public API via `__all__`.
- **Messages are sentence-case**: Start with a capital letter, no trailing period.
- **Comments**: Lowercase, explain *why* only. No changelog comments, no block-separator comments.
- **No test-only code in `src/`**: Tests adapt to the source, not the other way around.
- **No static integrity checks in `src/`**: Checks against static inputs belong in `tests/`.
- **No ADR references outside `docs/adr/`**: Never cite an ADR by number or filename in code, comments, messages or docs. State the constraint inline; the ADR keeps the deliberation.
- **Generic, not adopter-specific**: airloom is built on dlt, Cosmos and Airflow 3 primitives. Never name an adopting organisation, its repos or its code anywhere in the project.

## Decisions
- A design decision is written as an ADR in `docs/adr/NNNN-<the-decision-as-a-sentence>.md` when it is implemented, never ahead for the whole plan. Structure: title, context in prose, `## Considered Options`, `## Decision`, `## Consequences`.

## Project Structure
- `src/airloom/`: importer, project loading, spec models, kinds, operators, error positions
- `docs/adr/`: Architecture Decision Records
- `tests/unit/`: isolated tests, mirroring `src/airloom/` (`kinds/`, `operators/`); no network
- `tests/integration/`: runs on a real Airflow metadata DB through `airflow dags test`; dbt runs from its own virtualenv
- `tests/probes/`: subprocess probes for purity and import time
- `tests/fixtures/`: `bundle/` a sample DAG repo, `dbt_projects/` the dbt project its manifest is parsed from, `sources/` importable sources and callables

## Boundaries & Safety
- ✅ **Always do**: Lint, format, type check and test before finishing a task.
- ⚠️ **Ask first**: Before adding new dependencies to `pyproject.toml`.
- ⚠️ **Ask first**: Before modifying `tests/fixtures`. It is shared test infrastructure.

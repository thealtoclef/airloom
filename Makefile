# airloom developer task runner: the commands listed in AGENTS.md as one-liners.

.PHONY: help sync test test-unit test-integration lint format type-check all fixture-manifest

help:
	@echo "make sync              - set up the environment"
	@echo "make test              - run unit and integration tests"
	@echo "make test-unit         - run unit tests (fast, no network)"
	@echo "make test-integration  - run integration tests (real Airflow, dlt and dbt; builds a dbt venv once)"
	@echo "make lint              - ruff check --fix"
	@echo "make format            - ruff format"
	@echo "make type-check        - ty check"
	@echo "make all               - lint, format, type-check and unit tests"
	@echo "make fixture-manifest  - re-parse the sample dbt project into the sample bundle's pinned manifest"

sync:
	uv sync --all-extras

test: test-unit test-integration

test-unit:
	uv run pytest tests/unit

test-integration:
	uv run pytest tests/integration

lint:
	uv run ruff check --fix

format:
	uv run ruff format

type-check:
	uv run ty check

all: lint format type-check test-unit

# dbt runs in its own environment, pinned like the integration tier's
fixture-manifest:
	cd tests/fixtures/dbt_projects/demo && \
	AIRLOOM_DEMO_DUCKDB=/tmp/airloom-parse/warehouse.duckdb DBT_SEND_ANONYMOUS_USAGE_STATS=false \
	uvx --from dbt-core==1.12.8 --with dbt-duckdb==1.11.1 dbt parse \
		--profiles-dir ../../bundle/dbt --target-path /tmp/airloom-parse/target --log-path /tmp/airloom-parse/logs && \
	cp /tmp/airloom-parse/target/manifest.json ../../bundle/dbt/manifests/demo.json

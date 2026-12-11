"""`relation_source` reads a warehouse relation through its dlt destination, pushing incremental ranges down."""

from __future__ import annotations

import tempfile
from pathlib import Path
from typing import Any

import dlt
import duckdb
import pytest

from airloom.sources.relation import build_select

DUCKDB = "duckdb"


def bound(incremental: Any, *, last_value: Any) -> Any:
    """An incremental as dlt hands it to a resource once state has a last value."""
    incremental._cached_state = {"last_value": last_value}
    incremental.start_value = incremental._start_value = last_value
    return incremental


def render(**kwargs: Any) -> str:
    defaults: dict[str, Any] = {"database": "wh", "schema": "marts", "table": "orders", "columns": None}
    return build_select(**{**defaults, **kwargs}).sql(dialect=DUCKDB)


def test_selects_every_column_of_the_fully_qualified_relation() -> None:
    assert render(incremental=None) == 'SELECT * FROM "wh"."marts"."orders"'


def test_selects_only_the_declared_columns() -> None:
    assert render(columns=["id", "amount"], incremental=None) == 'SELECT "id", "amount" FROM "wh"."marts"."orders"'


def test_first_run_reads_everything() -> None:
    assert render(incremental=dlt.sources.incremental("id")) == 'SELECT * FROM "wh"."marts"."orders"'


@pytest.mark.parametrize(
    ("arguments", "where"),
    [
        ({}, '"id" >= 5'),
        ({"range_start": "open"}, '"id" > 5'),
        ({"last_value_func": min}, '"id" <= 5'),
        ({"end_value": 9}, '"id" >= 5 AND "id" < 9'),
        ({"end_value": 9, "range_end": "closed"}, '"id" >= 5 AND "id" <= 9'),
        ({"on_cursor_value_missing": "include"}, '"id" >= 5 OR "id" IS NULL'),
        ({"on_cursor_value_missing": "exclude"}, '"id" >= 5 AND NOT "id" IS NULL'),
    ],
)
def test_incremental_range_is_pushed_down_like_sql_table(arguments: dict[str, Any], where: str) -> None:
    incremental = bound(dlt.sources.incremental("id", **arguments), last_value=5)
    assert render(incremental=incremental) == f'SELECT * FROM "wh"."marts"."orders" WHERE {where}'


def test_row_order_follows_the_cursor() -> None:
    incremental = bound(dlt.sources.incremental("id", row_order="desc"), last_value=5)
    assert render(incremental=incremental).endswith('WHERE "id" >= 5 ORDER BY "id" DESC')


def test_a_custom_last_value_function_reads_everything() -> None:
    incremental = bound(dlt.sources.incremental("id", last_value_func=lambda values: values[-1]), last_value=5)
    assert render(incremental=incremental) == 'SELECT * FROM "wh"."marts"."orders"'


def test_loads_a_relation_incrementally_into_any_destination(tmp_path: Path) -> None:
    from airloom.operators.dlt import build_incremental
    from airloom.sources import relation_source

    warehouse = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(warehouse)) as connection:
        connection.sql("create schema marts; create table marts.orders as select * from range(3) t(id)")

    def load() -> dict[str, int]:
        source = relation_source(
            warehouse={"type": "duckdb", "config": {"credentials": str(warehouse)}},
            database="warehouse",
            schema="marts",
            table="orders",
            chunk_size=2,
        )
        source.resources["orders"].apply_hints(
            incremental=build_incremental({"cursor_path": "id", "last_value_func": "max"})
        )
        pipeline = dlt.pipeline(
            pipeline_name="reverse_etl__orders",
            pipelines_dir=tempfile.mkdtemp(dir=tmp_path),
            destination=dlt.destinations.duckdb(str(tmp_path / "apps.duckdb")),
            dataset_name="crm",
        )
        pipeline.run(source)
        return pipeline.last_trace.last_normalize_info.row_counts

    assert load()["orders"] == 3
    assert "orders" not in load()
    with duckdb.connect(str(warehouse)) as connection:
        connection.sql("insert into marts.orders values (3)")
    assert load()["orders"] == 1


def test_loads_a_relation_without_an_incremental(tmp_path: Path) -> None:
    from airloom.sources import relation_source

    warehouse = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(warehouse)) as connection:
        connection.sql("create schema marts; create table marts.users as select 1 as id, 'ada' as name")
    pipeline = dlt.pipeline(
        pipeline_name="reverse_etl__users",
        pipelines_dir=str(tmp_path / "pipelines"),
        destination=dlt.destinations.duckdb(str(tmp_path / "apps.duckdb")),
        dataset_name="crm",
    )

    source = relation_source(
        warehouse={"type": "duckdb", "config": {"credentials": str(warehouse)}},
        database="warehouse",
        schema="marts",
        table="users",
        columns=["name"],
    )
    pipeline.run(source)

    with duckdb.connect(str(tmp_path / "apps.duckdb"), read_only=True) as apps:
        assert apps.sql("select name from crm.users").fetchall() == [("ada",)]

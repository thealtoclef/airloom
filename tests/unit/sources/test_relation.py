"""`relation_source` reads a relation back out of its destination through dlt's dataset, pushing incremental ranges down."""

from __future__ import annotations

import tempfile
from pathlib import Path
from typing import Any

import dlt
import duckdb
import pytest
from dlt.dataset.relation import Relation
from dlt.destinations.impl.duckdb.sql_client import DuckDbSqlClient

from airloom.sources import relation_source
from airloom.sources.relation import open_relation, select_rows


def bound(incremental: Any, *, last_value: Any) -> Any:
    """An incremental as dlt hands it to a resource once state has a last value."""
    incremental._cached_state = {"last_value": last_value}
    incremental.start_value = incremental._start_value = last_value
    return incremental


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    path = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(path)) as connection:
        connection.sql(
            'create schema marts; create table marts."Orders" as select range as id, 1 as "Amount" from range(3)'
        )
    return path


@pytest.fixture
def orders(warehouse: Path) -> Relation:
    return open_relation(
        destination=dlt.destinations.duckdb(str(warehouse)), database="warehouse", schema="marts", table="Orders"
    )


def where(relation: Relation) -> str:
    return relation.to_sql().partition(" WHERE ")[2]


def test_reads_the_relation_under_dbts_own_names(orders: Relation) -> None:
    rows = select_rows(relation=orders, columns=["Amount"], incremental=None)

    assert 'FROM "marts"."Orders"' in rows.to_sql()
    assert rows.arrow().to_pylist() == [{"Amount": 1}] * 3


def test_a_relation_missing_from_the_destination_is_an_error(warehouse: Path) -> None:
    with pytest.raises(ValueError, match="Relation marts.nope is not in destination 'duckdb'"):
        open_relation(
            destination=dlt.destinations.duckdb(str(warehouse)), database="warehouse", schema="marts", table="nope"
        )


def test_a_relation_in_another_catalog_than_the_destinations_is_an_error(
    warehouse: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # duckdb names no catalog in its tables; a bigquery project or a snowflake database would be returned here
    monkeypatch.setattr(DuckDbSqlClient, "catalog_name", lambda self, quote=True, casefold=True: "analytics")

    with pytest.raises(
        ValueError,
        match="Relation marts_prod.marts.Orders is in 'marts_prod', but destination 'duckdb' reads from 'analytics'",
    ):
        open_relation(
            destination=dlt.destinations.duckdb(str(warehouse)), database="marts_prod", schema="marts", table="Orders"
        )


def test_first_run_reads_every_row_with_a_cursor_value(orders: Relation) -> None:
    incremental = dlt.sources.incremental("id")

    # sql cannot raise on a missing cursor value, so dlt's dataset leaves those rows out and warns
    assert where(select_rows(relation=orders, columns=None, incremental=incremental)) == 'NOT "Orders"."id" IS NULL'


@pytest.mark.parametrize(
    ("arguments", "condition"),
    [
        ({}, '"Orders"."id" >= CAST(1 AS BIGINT) AND NOT "Orders"."id" IS NULL'),
        ({"range_start": "open"}, '"Orders"."id" > CAST(1 AS BIGINT) AND NOT "Orders"."id" IS NULL'),
        ({"last_value_func": min}, '"Orders"."id" <= CAST(1 AS BIGINT) AND NOT "Orders"."id" IS NULL'),
        ({"on_cursor_value_missing": "include"}, '"Orders"."id" >= CAST(1 AS BIGINT) OR "Orders"."id" IS NULL'),
    ],
)
def test_incremental_range_is_pushed_down(orders: Relation, arguments: dict[str, Any], condition: str) -> None:
    incremental = bound(dlt.sources.incremental("id", **arguments), last_value=1)

    assert where(select_rows(relation=orders, columns=None, incremental=incremental)) == condition


@pytest.mark.parametrize(
    ("arguments", "order"),
    [({"row_order": "desc"}, "DESC"), ({"row_order": "asc", "last_value_func": min}, "DESC")],
)
def test_row_order_is_relative_to_the_cursor(orders: Relation, arguments: dict[str, Any], order: str) -> None:
    incremental = bound(dlt.sources.incremental("id", **arguments), last_value=1)

    assert select_rows(relation=orders, columns=None, incremental=incremental).to_sql().endswith(f'"id" {order}')


ORDERS = {"name": "orders", "database": "warehouse", "schema": "marts", "table": "Orders", "columns": None}


def test_each_relation_is_a_resource_of_its_own_writing_the_relations_table(warehouse: Path) -> None:
    source = relation_source(
        destination={"name": "warehouse", "type": "duckdb", "config": {"credentials": str(warehouse)}},
        relations=[ORDERS, {**ORDERS, "name": "order_copy"}],
    )

    # unlinked, so dlt decomposes them into a group each
    assert [list(group.selected_resources) for group in source.decompose("scc")] == [["orders"], ["order_copy"]]
    assert source.resources["order_copy"].compute_table_schema()["name"] == "Orders"


def test_loads_a_relation_incrementally_into_any_destination(tmp_path: Path, warehouse: Path) -> None:
    def load() -> dict[str, int]:
        source = relation_source(
            destination={"name": "warehouse", "type": "duckdb", "config": {"credentials": str(warehouse)}},
            relations=[ORDERS],
            chunk_size=2,
        )
        source.resources["orders"].apply_hints(incremental={"cursor_path": "id"})
        pipeline = dlt.pipeline(
            pipeline_name="warehouse__orders",
            pipelines_dir=tempfile.mkdtemp(dir=tmp_path),
            destination=dlt.destinations.duckdb(str(tmp_path / "apps.duckdb")),
            dataset_name="crm",
        )
        pipeline.run(source)
        return pipeline.last_trace.last_normalize_info.row_counts

    assert load()["orders"] == 3
    assert "orders" not in load()
    with duckdb.connect(str(warehouse)) as connection:
        connection.sql('insert into marts."Orders" values (3, 1)')
    assert load()["orders"] == 1


def test_loads_the_declared_columns_without_an_incremental(tmp_path: Path, warehouse: Path) -> None:
    pipeline = dlt.pipeline(
        pipeline_name="warehouse__orders",
        pipelines_dir=str(tmp_path / "pipelines"),
        destination=dlt.destinations.duckdb(str(tmp_path / "apps.duckdb")),
        dataset_name="crm",
    )

    source = relation_source(
        destination={"name": "warehouse", "type": "duckdb", "config": {"credentials": str(warehouse)}},
        relations=[{**ORDERS, "columns": ["Amount"]}],
    )
    pipeline.run(source)

    with duckdb.connect(str(tmp_path / "apps.duckdb"), read_only=True) as apps:
        assert apps.sql("select amount from crm.orders").fetchall() == [(1,)] * 3

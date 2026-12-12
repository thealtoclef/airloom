"""Asset URIs follow the physical location of a table, derived from the dlt destination that holds it."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest
from dlt.common.configuration import configspec
from dlt.common.configuration.specs import ConnectionStringCredentials
from dlt.common.destination.reference import DestinationReference

from airloom.assets import locate_destination
from airloom.manifest import DbtRelation


def relation(*, database: str | None, schema: str = "marts", alias: str = "orders") -> DbtRelation:
    return DbtRelation(
        unique_id=f"model.demo.{alias}",
        resource_type="model",
        name=alias,
        database=database,
        schema=schema,
        alias=alias,
        materialized="table",
    )


@pytest.mark.parametrize(
    ("destination", "uri"),
    [
        ({"type": "bigquery", "config": {"project_id": "my-project"}}, "bigquery://my-project/shop/orders"),
        (
            {"type": "bigquery", "config": {"credentials": {"project_id": "my-project"}}},
            "bigquery://my-project/shop/orders",
        ),
        (
            {"type": "postgres", "config": {"credentials": "postgresql://loader@db.example/analytics"}},
            "postgres://db.example:5432/analytics/shop/orders",
        ),
        (
            {"type": "dlt.destinations.redshift", "config": {"credentials": {"host": "rs", "database": "dw"}}},
            "redshift://rs:5439/dw/shop/orders",
        ),
        (
            {"type": "mssql", "config": {"credentials": "mssql://loader@sql.example:1433/dw"}},
            "mssql://sql.example:1433/dw/shop/orders",
        ),
        (
            {"type": "snowflake", "config": {"credentials": "snowflake://loader@org-account/dlt_data"}},
            "snowflake://org-account/DLT_DATA/SHOP/ORDERS",
        ),
        (
            {"type": "duckdb", "config": {"credentials": "/data/warehouse.duckdb"}},
            "duckdb://warehouse/shop/orders",
        ),
        ({"type": "filesystem", "config": {"bucket_url": "gs://lake/raw/"}}, "gs://lake/raw/shop/orders"),
        ({"type": "filesystem", "config": {"bucket_url": "file:///data/lake"}}, "file:///data/lake/shop/orders"),
    ],
)
def test_a_loaded_table_is_named_by_where_the_destination_keeps_it(destination: dict[str, Any], uri: str) -> None:
    assert locate_destination(destination).table_uri(dataset="shop", table="orders") == uri


def test_names_are_the_ones_dlt_writes() -> None:
    location = locate_destination({"type": "duckdb", "config": {"credentials": "/data/warehouse.duckdb"}})

    assert location.table_uri(dataset="Shop", table="CustomerOrders") == "duckdb://warehouse/shop/customer_orders"


def test_a_relation_in_another_catalog_is_named_by_its_own() -> None:
    location = locate_destination({"type": "bigquery", "config": {"project_id": "loader-project"}})

    assert location.relation_uri(relation(database="marts-project")) == "bigquery://marts-project/marts/orders"
    assert location.relation_uri(relation(database=None)) == "bigquery://loader-project/marts/orders"


def test_relation_names_are_kept_as_dbt_writes_them_folded_as_the_warehouse_folds() -> None:
    location = locate_destination({"type": "snowflake", "config": {"credentials": "snowflake://u@acct/analytics"}})

    assert (
        location.relation_uri(relation(database="analytics", alias="Orders"))
        == "snowflake://acct/ANALYTICS/MARTS/ORDERS"
    )


@configspec(init=False)
class DorisCredentials(ConnectionStringCredentials):
    drivername: str = "doris"
    port: int | None = 9030


def test_doris_tables_are_in_its_internal_catalog(monkeypatch: pytest.MonkeyPatch) -> None:
    # dlt's doris destination ships outside dlt's own release; its credentials are registered here as it does
    doris = SimpleNamespace(_factory=SimpleNamespace(spec=SimpleNamespace(credentials_type=lambda: DorisCredentials)))
    monkeypatch.setitem(DestinationReference.DESTINATIONS, "dlt.destinations.doris", doris)

    location = locate_destination({"type": "doris", "config": {"credentials": "doris://loader@doris-fe/"}})

    assert location.table_uri(dataset="crm", table="customers") == "doris://doris-fe:9030/internal/crm/customers"
    # dbt's doris adapter has one namespace level: a relation's database is its schema, not a catalog
    assert location.relation_uri(relation(database="marts")) == "doris://doris-fe:9030/internal/marts/orders"


def test_a_sink_has_no_location() -> None:
    assert locate_destination({"type": "destination", "config": {"destination_callable": "crm.push"}}) is None


def test_a_filesystem_holds_no_relations() -> None:
    location = locate_destination({"type": "filesystem", "config": {"bucket_url": "gs://lake"}})

    with pytest.raises(ValueError, match="Destination type 'filesystem' holds files, not dbt relations"):
        location.relation_uri(relation(database=None))


@pytest.mark.parametrize(
    ("destination", "message"),
    [
        ({"type": "bigquery", "config": {}}, "Destination type 'bigquery' needs its project_id"),
        ({"type": "postgres", "config": {"credentials": {"database": "dw"}}}, "needs its credentials.host"),
        ({"type": "duckdb", "config": {}}, "Destination type 'duckdb' needs its credentials.database"),
        ({"type": "filesystem", "config": {"bucket_url": "lake/raw"}}, "needs an absolute bucket_url"),
        ({"type": "weaviate", "config": {}}, "airloom has no asset URI convention for destination type 'weaviate'"),
        ({"type": "no_such_destination", "config": {}}, "dlt has no destination type 'no_such_destination'"),
        ({"type": "postgres", "config": {"credentials": "not a url"}}, "Destination type 'postgres' credentials"),
    ],
)
def test_a_destination_that_cannot_be_located_is_an_error(destination: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        locate_destination(destination)

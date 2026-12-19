"""
A dlt source that reads relations, such as dbt models, back out of the dlt destination that holds them.

No `from __future__ import annotations` here: dlt inspects the resource's annotations at run time to find its
optional incremental argument, and a string annotation is never optional to it.
"""

from collections.abc import Iterator, Mapping, Sequence
from contextlib import AbstractContextManager
from typing import Any, cast

import dlt
from dlt.common.destination import Destination
from dlt.common.schema import Schema
from dlt.common.schema.utils import new_table
from dlt.dataset.relation import Relation
from dlt.destinations.job_client_impl import SqlJobClientBase
from dlt.extract.incremental import Incremental


def open_relation(*, destination: Any, database: str | None, schema: str, table: str) -> Relation:
    """
    The relation `schema.table` in the destination, as a dlt dataset table.

    The destination reads from the catalog it is configured with (a BigQuery project, a Snowflake database). A
    relation in another catalog is an error naming both; give the spec a destination configured for it. A
    destination whose table names carry no catalog (DuckDB, Postgres) reads from the database it connects to.

    dlt queries only tables its schema knows, so the relation's columns and types are read from the destination and
    declared in a schema of their own. Its names are taken as they are (dlt's `direct` naming), and dlt folds them
    the way the destination folds identifiers.
    """
    dataset_schema = Schema(schema, normalizers={"names": "direct"})
    client = dlt.dataset(destination, schema, schema=dataset_schema).destination_client
    if not isinstance(client, SqlJobClientBase):
        raise TypeError(
            f"Destination {destination.destination_name!r} is not a SQL destination to read a relation from"
        )
    # dlt 1.33 annotates the exception arguments of `JobClientBase.__exit__` as never None
    with cast(AbstractContextManager[None], client):
        catalog = client.sql_client.catalog_name(quote=False)
        casefold = client.capabilities.casefold_identifier
        if catalog is not None and database is not None and catalog != casefold(database):
            raise ValueError(
                f"Relation {database}.{schema}.{table} is in {database!r}, but destination "
                f"{destination.destination_name!r} reads from {catalog!r}"
            )
        columns = dict(client.get_storage_tables([table])).get(table)
    if not columns:
        raise ValueError(f"Relation {schema}.{table} is not in destination {destination.destination_name!r}")
    dataset_schema.update_table(new_table(table, columns=list(columns.values())))
    return dlt.dataset(destination, schema, schema=dataset_schema).table(table)


def select_rows(*, relation: Relation, columns: Sequence[str] | None, incremental: Incremental[Any] | None) -> Relation:
    """
    The rows of `relation` to load: `columns` (all when None), within the incremental's current range.

    The range is pushed down as dlt's dataset incremental without advancing it; the resource's incremental still
    filters and deduplicates the rows and keeps the cursor in the pipeline's state.
    """
    if incremental is not None:
        relation = relation.incremental(incremental, advance=False)
        if incremental.row_order is not None:
            # dlt's row_order is relative to the cursor's direction, as in `sql_table`
            ascending = (incremental.row_order == "asc") == (incremental.last_value_func is max)
            relation = relation.order_by(incremental.cursor_path, "asc" if ascending else "desc")
    return relation.select(*columns) if columns else relation


@dlt.source(name="relation")
def relation_source(
    *,
    destination: Mapping[str, Any],
    relations: Sequence[Mapping[str, Any]],
    chunk_size: int = 50_000,
) -> Any:
    """
    A resource per relation, yielding its rows as Arrow tables of `chunk_size` rows. Each relation is a mapping of
    `name`, the resource's name, `database`, `schema` and `table`, where it is, and `columns`, the columns to read
    (None for all); its rows load into a table named after the relation, unless a `table_name` hint renames it.

    `database` is the relation's catalog as dbt names it (None where the adapter has none), checked against the
    destination's.

    `destination` is a dlt destination reference (`name`, `type` and `config`); dlt's dataset reads each relation
    through it, with its credentials and in its SQL dialect. An incremental applied to a resource as a hint is
    pushed down as a `WHERE` on its cursor, which must be a column of the relation.
    """
    factory = Destination.from_reference(
        destination["type"], destination_name=destination["name"], **destination["config"]
    )
    return [read_relation(factory=factory, relation=relation, chunk_size=chunk_size) for relation in relations]


def read_relation(*, factory: Any, relation: Mapping[str, Any], chunk_size: int) -> Any:
    @dlt.resource(name=relation["name"], table_name=relation["table"])
    def read(incremental: Incremental[Any] | None = None) -> Iterator[Any]:
        opened = open_relation(
            destination=factory, database=relation["database"], schema=relation["schema"], table=relation["table"]
        )
        rows = select_rows(relation=opened, columns=relation.get("columns"), incremental=incremental)
        yield from rows.iter_arrow(chunk_size=chunk_size)

    return read

"""
A dlt source that reads one warehouse relation, such as a dbt model, through the warehouse's dlt destination.

No `from __future__ import annotations` here: dlt inspects the resource's annotations at run time to find its
optional incremental argument, and a string annotation is never optional to it.
"""

import re
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any

import dlt
import sqlglot.expressions as sge
from dlt.common.destination import Destination
from dlt.extract.incremental import Incremental

from airloom.spec import COLUMN_NAME_PATTERN


def build_cursor_filter(*, incremental: Incremental[Any], cursor: sge.Column) -> sge.Expr | None:
    """
    The `WHERE` that pushes an incremental's range down to the warehouse, by the rules of dlt's `sql_table`.

    dlt still filters and deduplicates the rows it receives, so this only saves reading rows it would drop.
    """
    if incremental.last_value_func is max:
        start = sge.GTE if incremental.range_start == "closed" else sge.GT
        end = sge.LT if incremental.range_end == "open" else sge.LTE
    elif incremental.last_value_func is min:
        start = sge.LTE if incremental.range_start == "closed" else sge.LT
        end = sge.GT if incremental.range_end == "open" else sge.GTE
    else:
        # a custom last value function: read everything and let dlt filter
        return None
    condition: sge.Expr | None = None
    last_value, end_value = incremental.get_current_range()
    if last_value is not None:
        condition = start(this=cursor, expression=sge.convert(last_value))
        if end_value is not None:
            condition = sge.and_(condition, end(this=cursor, expression=sge.convert(end_value)))
        if incremental.on_cursor_value_missing == "include":
            condition = sge.or_(condition, sge.Is(this=cursor, expression=sge.Null()))
    if incremental.on_cursor_value_missing == "exclude":
        not_null = sge.Not(this=sge.Is(this=cursor, expression=sge.Null()))
        condition = not_null if condition is None else sge.and_(condition, not_null)
    return condition


def build_cursor_order(*, incremental: Incremental[Any], cursor: sge.Column) -> sge.Ordered | None:
    if incremental.row_order is None or incremental.last_value_func not in (max, min):
        return None
    # dlt's row_order is relative to the cursor's direction: "asc" means oldest first for max, newest first for min
    ascending = (incremental.row_order == "asc") == (incremental.last_value_func is max)
    return sge.Ordered(this=cursor, desc=not ascending)


def build_select(
    *,
    relation: str,
    columns: Sequence[str] | None,
    incremental: Incremental[Any] | None,
    dialect: str,
    casefold: Callable[[str], str],
) -> sge.Select:
    """
    Select from `relation` as dbt renders it, with the adapter's quoting, in the warehouse's dialect.

    Column names are case-folded the way the destination folds identifiers, then quoted.
    """
    projection = [sge.column(casefold(name), quoted=True) for name in columns] if columns else [sge.Star()]
    query = sge.select(*projection).from_(sge.to_table(relation, dialect=dialect))
    if incremental is None:
        return query
    if not re.fullmatch(COLUMN_NAME_PATTERN, incremental.cursor_path):
        raise ValueError(f"Cursor path {incremental.cursor_path!r} must be a column name to read a relation")
    cursor = sge.column(casefold(incremental.cursor_path), quoted=True)
    if (condition := build_cursor_filter(incremental=incremental, cursor=cursor)) is not None:
        query = query.where(condition)
    if (order := build_cursor_order(incremental=incremental, cursor=cursor)) is not None:
        query = query.order_by(order)
    return query


@dlt.source(name="relation")
def relation_source(
    *,
    warehouse: Mapping[str, Any],
    relation: str,
    schema: str,
    table: str,
    columns: Sequence[str] | None = None,
    chunk_size: int = 50_000,
) -> Any:
    """
    One resource named `table`, yielding the rows of `relation` as Arrow tables of `chunk_size` rows.

    `warehouse` is a dlt destination reference (`type` and `config`); its own SQL client and credentials do the
    reading, in its own dialect, opened on dataset `schema`. `relation` is the fully qualified name as dbt renders it
    (`relation_name` in the manifest). An incremental applied to the resource as a hint is pushed down as a `WHERE`.
    """
    destination = Destination.from_reference(warehouse["type"], **warehouse["config"])

    @dlt.resource(name=table)
    def read_relation(incremental: Incremental[Any] | None = None) -> Iterator[Any]:
        dataset = dlt.dataset(destination, schema)
        # dlt annotates the exception arguments of `SqlClientBase.__exit__` as never None
        with dataset.sql_client as client:  # ty: ignore[invalid-context-manager]
            capabilities = client.capabilities
            dialect = capabilities.sqlglot_dialect
            if dialect is None:
                raise ValueError(f"Warehouse {warehouse['type']!r} has no SQL dialect to read a relation with")
            query = build_select(
                relation=relation,
                columns=columns,
                incremental=incremental,
                dialect=dialect,
                casefold=capabilities.casefold_identifier,
            )
            with client.execute_query(query.sql(dialect=dialect)) as cursor:
                yield from cursor.iter_arrow(chunk_size=chunk_size)

    return read_relation

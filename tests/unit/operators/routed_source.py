"""A dlt source whose one resource routes its rows to tables by name, as a change stream does."""

from collections.abc import Iterator
from typing import Any

import dlt
from dlt.extract import DltResource


@dlt.source(name="routed")
def routed_source() -> DltResource:
    @dlt.resource
    def changes() -> Iterator[Any]:
        for table in ("orders", "customers"):
            yield dlt.mark.with_table_name({"id": 1}, table)

    return changes

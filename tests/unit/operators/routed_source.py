"""A dlt source whose one resource routes its rows to tables by name, as a change stream does."""

import dlt


@dlt.source(name="routed")
def routed_source():
    @dlt.resource
    def changes():
        for table in ("orders", "customers"):
            yield dlt.mark.with_table_name({"id": 1}, table)

    return changes

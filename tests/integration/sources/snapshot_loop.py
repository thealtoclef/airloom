"""A dlt source standing in for a replication source whose initial snapshot takes `runs` runs to complete."""

from collections.abc import Iterator
from typing import Any

import dlt
from dlt.extract import DltResource
from dlt.sources.helpers.replication.cdcx import SNAPSHOT_PENDING


@dlt.source(name="snapshot")
def snapshot_source(runs: int = 3) -> DltResource:
    @dlt.resource(name="cdc", primary_key="id", write_disposition="merge")
    def cdc() -> Iterator[dict[str, Any]]:
        state = dlt.current.resource_state()
        state["taken"] = state.get("taken", 0) + 1
        # the key and place dlt's replication sources keep a pending snapshot under
        if state["taken"] < runs:
            state[SNAPSHOT_PENDING] = True
        else:
            state.pop(SNAPSHOT_PENDING, None)
        yield {"id": state["taken"]}

    return cdc

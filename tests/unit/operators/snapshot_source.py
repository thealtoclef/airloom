"""A dlt source standing in for a replication source whose initial snapshot is split across runs."""

from collections.abc import Iterator
from typing import Any

import dlt
from dlt.extract import DltResource
from dlt.sources.helpers.replication.cdcx import SNAPSHOT_PENDING


@dlt.source(name="snapshot")
def snapshot_source(pending: bool = False) -> DltResource:
    @dlt.resource(name="cdc")
    def cdc() -> Iterator[dict[str, Any]]:
        dlt.current.resource_state()[SNAPSHOT_PENDING] = pending
        yield {"id": 1}

    return cdc

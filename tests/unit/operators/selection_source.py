"""A dlt source with one resource dlt leaves out unless selected explicitly."""

from collections.abc import Iterator
from typing import Any

import dlt
from dlt.extract import DltResource


@dlt.source(name="selection")
def selection_source() -> tuple[DltResource, DltResource]:
    @dlt.resource(selected=False)
    def hidden() -> Iterator[dict[str, Any]]:
        yield {"id": 1}

    @dlt.resource
    def visible() -> Iterator[dict[str, Any]]:
        yield {"id": 2}

    return hidden, visible

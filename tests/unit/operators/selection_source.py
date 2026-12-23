"""A dlt source with one resource dlt leaves out unless selected explicitly."""

import dlt


@dlt.source(name="selection")
def selection_source():
    @dlt.resource(selected=False)
    def hidden():
        yield {"id": 1}

    @dlt.resource
    def visible():
        yield {"id": 2}

    return hidden, visible

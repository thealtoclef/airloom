"""A dummy dlt source: `users` with a `user_details` transformer, plus an independent `orders`."""

from __future__ import annotations

import dlt


@dlt.source(name="demo")
def demo_source(api_token: str = dlt.secrets.value):
    if not api_token:
        raise ValueError("api_token is empty")

    @dlt.resource(primary_key="id", write_disposition="merge")
    def users():
        yield [
            {"id": 1, "name": "ada", "updated_at": "2026-01-01"},
            {"id": 2, "name": "bob", "updated_at": "2026-01-02"},
        ]

    @dlt.transformer(data_from=users)
    def user_details(page):
        for user in page if isinstance(page, list) else [page]:
            yield {"user_id": user["id"], "name_length": len(user["name"])}

    @dlt.resource(primary_key="id")
    def orders():
        yield [{"id": 10, "user_id": 1, "created_at": "2026-01-03"}]

    return users, user_details, orders

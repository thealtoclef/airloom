"""
The asset URI of a table, derived from where the dlt destination holding it keeps its tables.

Airflow's providers and OpenLineage name a table by its physical location, in Trino's shape:
`{scheme}://{server}/{catalog}/{schema}/{table}`. A warehouse whose catalog is its address (a BigQuery project, a
DuckDB file) has no server part, and dlt's filesystem destination keeps a table under its bucket as
`{bucket_url}/{dataset}/{table}`. A URI is never written by hand, so a downstream schedule names a table by the
warehouse that holds it.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Any, Literal
from urllib.parse import quote, urlsplit


@dataclass(frozen=True)
class Location:
    """
    Where a destination keeps its tables: the URI's scheme, its server (None when the catalog is the address) and
    the catalog the destination writes to.

    `relations` says how a relation's `database` maps to a catalog: `database` when it names one, `own` when the
    warehouse has a single catalog (Doris, where dbt's database is the schema), None when the destination holds
    files rather than relations.
    """

    destination_type: str
    scheme: str
    server: str | None
    catalog: str
    relations: Literal["database", "own"] | None = "database"
    casefold: Callable[[str], str] = str
    # a filesystem catalog is a path under the bucket, kept as it is written
    quote_catalog: bool = True

    def table_uri(self, *, dataset: str, table: str) -> str:
        """The URI of a table dlt loads, under the names dlt's default naming gives the dataset and the table."""
        from dlt.common.normalizers.naming.snake_case import NamingConvention

        naming = NamingConvention()
        return self.format_uri(
            catalog=self.catalog,
            names=[naming.normalize_table_identifier(dataset), naming.normalize_table_identifier(table)],
        )

    def dataset_uri(self, dataset: str) -> str:
        """The URI of the dataset dlt loads tables into, the parent of their URIs."""
        from dlt.common.normalizers.naming.snake_case import NamingConvention

        return self.format_uri(catalog=self.catalog, names=[NamingConvention().normalize_table_identifier(dataset)])

    def relation_uri(self, *, database: str | None, schema: str, table: str) -> str:
        """
        The URI of a relation in the warehouse, such as one dbt builds, under its own names; a null database is the
        warehouse's own catalog.
        """
        if self.relations is None:
            raise ValueError(f"Destination type {self.destination_type!r} holds files, not relations")
        catalog = database if self.relations == "database" and database is not None else self.catalog
        return self.format_uri(catalog=catalog, names=[schema, table])

    def format_uri(self, *, catalog: str, names: Sequence[str]) -> str:
        """The URI of a name path under the catalog: a schema, or a schema and a table."""
        folded = [self.casefold(catalog), *(self.casefold(name) for name in names)]
        parts = [
            quote(folded[0], safe="") if self.quote_catalog else folded[0],
            *(quote(name, safe="") for name in folded[1:]),
        ]
        if self.server is not None:
            parts.insert(0, self.server)
        return f"{self.scheme}://{'/'.join(parts)}"


Locator = Callable[[str, Mapping[str, Any], Any], Location]


def read_credentials(*, destination_type: str, config: Mapping[str, Any], factory: Any) -> Any:
    """The `credentials` written in `config`, parsed by dlt's credentials class for the destination type."""
    from dlt.common.exceptions import DltException

    credentials = factory.spec.credentials_type()()
    try:
        if isinstance(config.get("credentials"), str):
            credentials.parse_native_representation(config["credentials"])
        elif isinstance(config.get("credentials"), Mapping):
            credentials.update(config["credentials"])
    except DltException as exc:
        raise ValueError(f"Destination type {destination_type!r} credentials cannot be read: {exc}") from exc
    return credentials


def require(value: Any, *, destination_type: str, field: str) -> Any:
    if not value:
        raise ValueError(f"Destination type {destination_type!r} needs its {field} to name its tables' asset URIs")
    return value


def locate_server_database(scheme: str) -> Locator:
    """A warehouse reached at `host:port` whose credentials name the database (catalog) it writes to."""

    def locate(destination_type: str, config: Mapping[str, Any], factory: Any) -> Location:
        credentials = read_credentials(destination_type=destination_type, config=config, factory=factory)
        host = require(credentials.host, destination_type=destination_type, field="credentials.host")
        database = require(credentials.database, destination_type=destination_type, field="credentials.database")
        return Location(
            destination_type=destination_type, scheme=scheme, server=f"{host}:{credentials.port}", catalog=database
        )

    return locate


def locate_bigquery(destination_type: str, config: Mapping[str, Any], factory: Any) -> Location:
    credentials = read_credentials(destination_type=destination_type, config=config, factory=factory)
    # dlt loads into the configured project_id, and into the credentials' project without one
    project = require(
        config.get("project_id") or credentials.project_id, destination_type=destination_type, field="project_id"
    )
    return Location(destination_type=destination_type, scheme="bigquery", server=None, catalog=project)


def locate_snowflake(destination_type: str, config: Mapping[str, Any], factory: Any) -> Location:
    credentials = read_credentials(destination_type=destination_type, config=config, factory=factory)
    account = require(credentials.host, destination_type=destination_type, field="credentials.host")
    database = require(credentials.database, destination_type=destination_type, field="credentials.database")
    # snowflake folds unquoted names to upper case, and dlt folds the names it writes the same way
    return Location(
        destination_type=destination_type, scheme="snowflake", server=account, catalog=database, casefold=str.upper
    )


def locate_duckdb(destination_type: str, config: Mapping[str, Any], factory: Any) -> Location:
    credentials = read_credentials(destination_type=destination_type, config=config, factory=factory)
    path = require(credentials.database, destination_type=destination_type, field="credentials.database")
    # duckdb names a database file's catalog after the file
    return Location(destination_type=destination_type, scheme="duckdb", server=None, catalog=PurePosixPath(path).stem)


def locate_doris(destination_type: str, config: Mapping[str, Any], factory: Any) -> Location:
    credentials = read_credentials(destination_type=destination_type, config=config, factory=factory)
    host = require(credentials.host, destination_type=destination_type, field="credentials.host")
    # dlt loads into doris's internal catalog, the one dbt's doris adapter builds in
    return Location(
        destination_type=destination_type,
        scheme="doris",
        server=f"{host}:{credentials.port}",
        catalog="internal",
        relations="own",
    )


def locate_filesystem(destination_type: str, config: Mapping[str, Any], factory: Any) -> Location:
    bucket = urlsplit(str(config.get("bucket_url") or ""))
    if not bucket.scheme:
        raise ValueError(
            f"Destination type {destination_type!r} needs an absolute bucket_url to name its tables' asset URIs"
        )
    return Location(
        destination_type=destination_type,
        scheme=bucket.scheme,
        server=bucket.netloc,
        catalog=bucket.path.strip("/"),
        relations=None,
        quote_catalog=False,
    )


# the destination types airloom names tables of, by dlt's full type; the scheme is Airflow's where a provider
# registers one
LOCATORS: dict[str, Locator] = {
    "dlt.destinations.bigquery": locate_bigquery,
    "dlt.destinations.snowflake": locate_snowflake,
    "dlt.destinations.postgres": locate_server_database("postgres"),
    "dlt.destinations.redshift": locate_server_database("redshift"),
    "dlt.destinations.mssql": locate_server_database("mssql"),
    "dlt.destinations.duckdb": locate_duckdb,
    "dlt.destinations.doris": locate_doris,
    "dlt.destinations.filesystem": locate_filesystem,
}


# a `@dlt.destination` sink hands rows to a function and keeps no table anywhere
SINK_TYPE = "dlt.destinations.destination"


def locate_destination(destination: Mapping[str, Any]) -> Location | None:
    """
    Where a destination (`type` and `config`, as dlt's destination factory takes them) keeps its tables; None for a
    sink, whose tables are therefore no assets.

    Only the values written in `config` are read, credentials through dlt's own credentials class for the type;
    dlt's config providers are not, so the location is the same wherever it is derived.
    """
    from dlt.common.destination.reference import DestinationReference
    from dlt.common.exceptions import DltException

    # a dotted type is looked up in dlt's registry only, never as a named destination in dlt's config
    destination_type = DestinationReference.normalize_type(destination["type"])
    try:
        factory = DestinationReference.ensure_factory(DestinationReference.find(destination_type))
    except DltException as exc:
        raise ValueError(f"dlt has no destination type {destination['type']!r}") from exc
    if destination_type == SINK_TYPE:
        return None
    if destination_type not in LOCATORS:
        raise ValueError(
            f"airloom has no asset URI convention for destination type {destination['type']!r}; "
            f"known: {sorted(name.rpartition('.')[2] for name in LOCATORS)}"
        )
    return LOCATORS[destination_type](destination["type"], destination["config"], factory)

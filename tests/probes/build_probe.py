"""
Build every DAG in a bundle in a fresh interpreter and report what the build touched.

Run as a subprocess by the tests, so the environment can be cleared and hash seeds varied.
Prints one JSON document on the last line of stdout.
"""

from __future__ import annotations

import contextlib
import json
import os
import socket
import sys
import time
from pathlib import Path
from typing import Any
from unittest import mock

bundle = Path(sys.argv[1])
events: set[tuple[str, str]] = set()
env_reads: set[str] = set()
state = {"watching": False, "phase": "cold"}
read_env = type(os.environ).__getitem__


def audit(event: str, args: tuple[Any, ...]) -> None:
    if not state["watching"]:
        return
    if event == "open":
        path, mode, flags = args
        writes = (isinstance(mode, str) and any(c in mode for c in "wax+")) or (
            isinstance(flags, int) and flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT)
        )
        if writes and isinstance(path, (str, bytes, os.PathLike)):
            events.add(("write", os.fsdecode(path)))
    elif event in {"socket.connect", "socket.getaddrinfo", "socket.gethostbyname"}:
        events.add(("network", event))
    elif event in {"subprocess.Popen", "os.system", "os.posix_spawn", "os.exec"}:
        events.add(("subprocess", event))


def record_env_read(environ: Any, key: str) -> str:
    if state["watching"]:
        env_reads.add(f"{state['phase']}:{key}")
    return read_env(environ, key)


def refuse(*args: Any, **kwargs: Any) -> Any:
    raise RuntimeError("Network access during DAG build")


sys.addaudithook(audit)
with contextlib.ExitStack() as patches:
    patches.enter_context(mock.patch.object(type(os.environ), "__getitem__", record_env_read))
    patches.enter_context(mock.patch.object(socket.socket, "connect", refuse))
    patches.enter_context(mock.patch.object(socket, "getaddrinfo", refuse))

    from airflow.dag_processing.dagbag import DagBag
    from airflow.models.serialized_dag import SerializedDagModel
    from airflow.sdk import Connection, Variable
    from airflow.serialization.serialized_objects import DagSerialization

    patches.enter_context(mock.patch.object(Variable, "get", side_effect=RuntimeError("Variable.get during build")))
    patches.enter_context(mock.patch.object(Connection, "get", side_effect=RuntimeError("Connection.get during build")))

    state["watching"] = True
    started = time.perf_counter()
    DagBag(dag_folder=bundle, bundle_path=bundle, bundle_name="probe")
    cold_seconds = time.perf_counter() - started
    state["phase"] = "warm"
    started = time.perf_counter()
    bag = DagBag(dag_folder=bundle, bundle_path=bundle, bundle_name="probe")
    warm_seconds = time.perf_counter() - started
    state["watching"] = False

dags = {}
for dag_id, dag in sorted(bag.dags.items()):
    data = DagSerialization.to_dict(dag)
    data["dag"].pop("fileloc", None)
    dags[dag_id] = {
        "hash": SerializedDagModel.hash(DagSerialization.to_dict(dag)),
        "json": json.dumps(data, sort_keys=True),
    }

print(
    json.dumps(
        {
            "import_errors": bag.import_errors,
            "dags": dags,
            "events": sorted(events),
            "env_reads": sorted(env_reads),
            "cold_seconds": cold_seconds,
            "warm_seconds": warm_seconds,
        }
    )
)

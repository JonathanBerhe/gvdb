"""The ``gvdb`` command: everyday operations on a running GVDB server."""

from __future__ import annotations

import argparse
import json
import os
import sys
from importlib.metadata import version
from itertools import islice
from typing import Iterable, Iterator, Optional

import grpc

from gvdb.client import INDEX_TYPES, METRICS, GVDBClient

UPSERT_BATCH_SIZE = 1000


def _print(record: dict) -> None:
    print(json.dumps(record, ensure_ascii=False))


def _check_vector(value) -> list[float]:
    if not isinstance(value, list) or not all(
        isinstance(x, (int, float)) for x in value
    ):
        raise ValueError("a vector must be a JSON array of numbers")
    return value


def _parse_record(line: str) -> dict:
    record = json.loads(line)
    if not isinstance(record, dict) or not (
        {"id", "vector"} <= record.keys() <= {"id", "vector", "metadata"}
    ):
        raise ValueError(
            'expected an object with "id", "vector" and, optionally, "metadata"'
        )
    if not isinstance(record["id"], int):
        raise ValueError("an id must be an integer")
    _check_vector(record["vector"])
    # The client drops a metadata value of another type without an error.
    metadata = record.get("metadata", {})
    if not isinstance(metadata, dict) or not all(
        isinstance(value, (str, int, float)) for value in metadata.values()
    ):
        raise ValueError(
            "metadata must be an object of strings, numbers and booleans, "
            "without nested values or nulls"
        )
    return record


def _read_records(lines: Iterable[str]) -> Iterator[dict]:
    for number, line in enumerate(lines, start=1):
        if not line.strip():
            continue
        try:
            record = _parse_record(line)
        except ValueError as error:
            raise ValueError(f"line {number}: {error}") from None
        yield record


def _health(client: GVDBClient, args: argparse.Namespace) -> None:
    _print({"message": client.health_check()})


def _stats(client: GVDBClient, args: argparse.Namespace) -> None:
    _print(client.get_stats())


def _collections(client: GVDBClient, args: argparse.Namespace) -> None:
    for collection in client.list_collections():
        _print(vars(collection))


def _create(client: GVDBClient, args: argparse.Namespace) -> None:
    collection_id = client.create_collection(
        args.collection,
        dimension=args.dimension,
        metric=args.metric,
        index_type=args.index,
    )
    _print({"name": args.collection, "id": collection_id})


def _drop(client: GVDBClient, args: argparse.Namespace) -> None:
    client.drop_collection(args.collection)
    _print({"dropped": args.collection})


def _upsert(client: GVDBClient, args: argparse.Namespace) -> None:
    upserted = 0
    lines = sys.stdin if args.file == "-" else open(args.file, encoding="utf-8")
    try:
        with lines:
            records = _read_records(lines)
            while batch := list(islice(records, UPSERT_BATCH_SIZE)):
                result = client.upsert(
                    args.collection,
                    ids=[record["id"] for record in batch],
                    vectors=[record["vector"] for record in batch],
                    metadata=[record.get("metadata", {}) for record in batch],
                )
                upserted += result["upserted_count"]
    finally:
        # After an error, the batches before it are on the server.
        _print({"upserted": upserted})


def _get(client: GVDBClient, args: argparse.Namespace) -> None:
    vectors = client.get(args.collection, args.ids)
    for vector in vectors:
        _print(vector)
    missing = set(args.ids) - {vector["id"] for vector in vectors}
    if missing:
        raise ValueError(f"not found: {', '.join(map(str, sorted(missing)))}")


def _list(client: GVDBClient, args: argparse.Namespace) -> None:
    page = client.list_vectors(
        args.collection, limit=args.limit, offset=args.offset, include_metadata=True
    )
    for vector in page.vectors:
        if not args.vectors:
            del vector["vector"]
        _print(vector)
    if page.has_more:
        print(
            f"{page.total_count} vectors in total. "
            f"Next page: --offset {args.offset + args.limit}",
            file=sys.stderr,
        )


def _search(client: GVDBClient, args: argparse.Namespace) -> None:
    text = sys.stdin.read() if args.vector == "-" else args.vector
    try:
        query = json.loads(text)
    except json.JSONDecodeError:
        query = None
    results = client.search(
        args.collection,
        _check_vector(query),
        top_k=args.top_k,
        filter_expression=args.filter,
        return_metadata=True,
    )
    for result in results:
        record = vars(result)
        if result.metadata is None:
            del record["metadata"]
        _print(record)


def _delete(client: GVDBClient, args: argparse.Namespace) -> None:
    _print({"deleted": client.delete(args.collection, args.ids)})


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="gvdb",
        description="Work with a running GVDB server. "
        "Each command prints its result as JSON, one object per line.",
    )
    parser.add_argument(
        "--address",
        default=os.environ.get("GVDB_ADDRESS") or "localhost:50051",
        help="server address (default: $GVDB_ADDRESS, else localhost:50051)",
    )
    parser.add_argument(
        "--api-key",
        default=os.environ.get("GVDB_API_KEY"),
        help="API key (default: $GVDB_API_KEY)",
    )
    parser.add_argument("--tls", action="store_true", help="connect with TLS")
    parser.add_argument("--version", action="version", version=version("gvdb"))
    commands = parser.add_subparsers(metavar="COMMAND", required=True)

    def add(name: str, run, help: str, collection: bool = True):
        command = commands.add_parser(name, help=help, description=help)
        command.set_defaults(run=run)
        if collection:
            command.add_argument("collection", metavar="COLLECTION")
        return command

    add("health", _health, "check that the server answers", collection=False)
    add("stats", _stats, "show the server statistics", collection=False)
    add("collections", _collections, "list the collections", collection=False)

    create = add("create", _create, "create a collection")
    create.add_argument("--dimension", type=int, required=True)
    create.add_argument("--metric", choices=METRICS, default="l2", help="default: l2")
    create.add_argument(
        "--index", choices=INDEX_TYPES, default="hnsw", help="default: hnsw"
    )

    add("drop", _drop, "delete a collection and all its vectors")

    upsert = add("upsert", _upsert, "add vectors, or replace those with the same ID")
    upsert.add_argument(
        "file",
        metavar="FILE",
        help='one JSON object per line: {"id": 1, "vector": [0.1, 0.2], '
        '"metadata": {"color": "red"}}. Use - for standard input',
    )

    get = add("get", _get, "show vectors by ID")
    get.add_argument("ids", metavar="ID", type=int, nargs="+")

    list_ = add("list", _list, "list the IDs and the metadata of a collection")
    list_.add_argument("--limit", type=int, default=20, help="default: 20")
    list_.add_argument("--offset", type=int, default=0, help="default: 0")
    list_.add_argument("--vectors", action="store_true", help="show the vectors too")

    search = add("search", _search, "find the nearest vectors, closest first")
    search.add_argument(
        "vector",
        metavar="VECTOR",
        help="JSON array such as '[0.1, 0.2]'. Use - for standard input",
    )
    search.add_argument("--top-k", type=int, default=10, help="default: 10")
    search.add_argument(
        "--filter", default="", help="metadata filter such as \"color = 'red'\""
    )

    delete = add("delete", _delete, "delete vectors by ID")
    delete.add_argument("ids", metavar="ID", type=int, nargs="+")

    return parser


def main(argv: Optional[list[str]] = None) -> None:
    args = _build_parser().parse_args(argv)
    try:
        with GVDBClient(args.address, api_key=args.api_key, tls=args.tls) as client:
            args.run(client, args)
    except grpc.RpcError as error:
        sys.exit(f"gvdb: {error.code().name}: {error.details()}")
    except (OSError, ValueError) as error:
        sys.exit(f"gvdb: {error}")
    except KeyboardInterrupt:
        sys.exit(130)

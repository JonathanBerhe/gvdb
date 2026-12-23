# Client API

Reference for `GVDBClient`. Signatures mirror [`clients/python/gvdb/client.py`](https://github.com/JonathanBerhe/gvdb/blob/main/clients/python/gvdb/client.py) — follow that file for the source of truth.

## Connection

```python
from gvdb import GVDBClient

client = GVDBClient(
    "localhost:50051",
    api_key="your-key",     # optional. Required if RBAC is enabled.
    timeout=30.0,           # per-RPC timeout in seconds
    tls=False,              # set True to connect with TLS and system CAs
    credentials=None,       # optional grpc.ChannelCredentials for custom CA or mTLS
    channel=None,           # optional pre-built grpc.Channel. The caller closes it.
)

client.health_check()       # -> status string
client.get_stats()          # -> dict of server stats
client.close()
```

`GVDBClient` is a context manager:

```python
with GVDBClient("localhost:50051") as client:
    client.health_check()
```

The client uses an insecure gRPC channel by default. If the server uses TLS, set `tls=True` or pass `credentials=grpc.ssl_channel_credentials(...)`. You can also pass a pre-built `channel`. Use TLS when you pass `api_key`.

## Collection management

```python
client.create_collection(
    "my_collection",
    dimension=768,
    metric="l2",              # "l2" | "ip" | "cosine"
    index_type="hnsw",        # "flat" | "hnsw" | "ivf_flat" | "ivf_pq"
                              # | "ivf_sq" | "turboquant" | "ivf_turboquant" | "auto"
    num_shards=0,             # 0 = server default, at most 1000
    replication_factor=0,     # copies of each shard, 0 = server default (1)
)
# returns the new collection_id (int)

client.list_collections()     # -> list[CollectionInfo(name, id, dimension, vector_count)]
client.drop_collection("my_collection")
```

A collection name has 1 to 255 characters: ASCII letters, digits, `_` and `-`. The server refuses another name with `INVALID_ARGUMENT`. It also refuses `"ivf_pq"` with a dimension that is not a multiple of 8.

On a cluster, `vector_count` comes from the heartbeats of the data nodes, so it can be 2 seconds old.

`replication_factor` can be at most the number of data nodes. A single node takes only 1. See [Replication and fault tolerance](../getting-started/distributed-cluster.md#replication-and-fault-tolerance).

In a cluster, a create or a drop fails when a data node does not answer. A failed create leaves no collection. After a failed drop, the collection stays in the list without a part of its vectors, and you can drop it again.

## Writes

### Insert

```python
inserted_count = client.insert(
    "my_collection",
    ids=[1, 2, 3],
    vectors=[[0.1]*768, [0.2]*768, [0.3]*768],
    metadata=[{"cat": "a"}, {"cat": "b"}, {"cat": "c"}],   # optional
    sparse_vectors=[{42: 0.8}, {137: 0.3}, {2048: 1.2}],   # optional, dict[int, float]
    ttl_seconds=[3600, 3600, 0],                           # optional; 0 = no expiration
)
```

Notes:

- **Sparse vectors** are plain `dict[int, float]` — there is no `SparseVector` class.
- **`ttl_seconds`** is a **relative** duration (not an absolute timestamp).
- Metadata values can be `int`, `float`, `str`, or `bool`. Nested dicts or lists are not preserved.

### Upsert

```python
result = client.upsert(
    "my_collection",
    ids=[1, 2],
    vectors=[[0.1]*768, [0.2]*768],
    metadata=[{"cat": "a"}, {"cat": "b"}],     # optional
    sparse_vectors=[{42: 0.8}, {137: 0.3}],    # optional, dict[int, float]
    ttl_seconds=[3600, 0],                     # optional; 0 = no expiration
)
# result == {"upserted_count": 2, "inserted_count": 1, "updated_count": 1}
```

`upsert` replaces an existing id in the segment that holds it, and adds a new id. The new record replaces the whole old one. An existing vector loses its old metadata, sparse vector and TTL when the call does not give new ones. When an id comes twice in one call, the last entry wins. When a sealed segment holds one of the ids, the call fails with `FAILED_PRECONDITION` and writes nothing. See [Segment lifecycle](../features/persistence.md#segment-lifecycle).

### Stream insert

For large batches, use `stream_insert` — it chunks the ids/vectors into `batch_size` pieces and uses a gRPC client-streaming RPC:

```python
total = client.stream_insert(
    "my_collection",
    ids=list(range(1_000_000)),
    vectors=big_vector_list,
    batch_size=10_000,
    metadata=None,
    sparse_vectors=None,   # optional, dict[int, float] per vector
    ttl_seconds=None,      # optional, one value per vector
)
```

The server writes each chunk as one `insert` call, so `batch_size` can be at most 50,000.

### Delete

```python
deleted_count = client.delete("my_collection", ids=[1, 2])
```

Deletion by metadata filter is not exposed in the current SDK.

### Update metadata

Update the metadata for a single vector:

```python
client.update_metadata(
    "my_collection",
    vector_id=42,
    metadata={"cat": "updated"},
    merge=True,     # True: patch existing keys; False: replace entire metadata
)
```

## Reads

### Get by ID

```python
rows = client.get("my_collection", ids=[1, 2, 3], return_metadata=True)
# rows == [{"id": 1, "vector": [...], "metadata": {...}}, ...]
```

The method returns a list of dicts with `id`, `vector`, and `metadata`. The `metadata` key is present only if `return_metadata=True` and the vector has metadata.

### List vectors

```python
page = client.list_vectors("my_collection", limit=20, offset=0, include_metadata=True)
# page.vectors == [{"id": 1, "vector": [...], "metadata": {...}}, ...]
# page.total_count == number of vectors in the collection
# page.has_more is True when more vectors follow the page
```

The method returns one page of the vectors of the collection as a `ListVectorsResult`. To read every vector, add the length of each page to `offset` until `has_more` is `False`.

### Search

```python
results = client.search(
    "my_collection",
    query_vector=[0.1]*768,
    top_k=10,
    filter_expression="cat = 'a' AND price < 100.0",   # optional; empty string disables
    return_metadata=True,
)
for r in results:
    print(r.id, r.distance, r.metadata)
```

`SearchResult` is a dataclass with `id: int`, `distance: float`, and `metadata: dict | None`. A lower `distance` is a closer match, and the results come back closest first. [Distance metrics](../features/vector-search.md#distance-metrics) gives the distance of each metric.

### Range search

```python
results = client.range_search(
    "my_collection",
    query_vector=[0.1]*768,
    radius=0.8,
    max_results=1000,
    filter_expression="",
    return_metadata=False,
)
```

The search returns the vectors whose distance is at most `radius`, closest first. `max_results` keeps the nearest ones. Use `radius` for an `l2` or a `cosine` collection.

For an `ip` collection, set `similarity_threshold`, the smallest dot product of a result, and no radius:

```python
results = client.range_search(
    "my_ip_collection",
    query_vector=[0.1]*768,
    similarity_threshold=0.75,
)
```

### Hybrid search

```python
results = client.hybrid_search(
    "my_collection",
    query_vector=[0.1]*768,          # optional
    text_query="running shoes",       # optional
    sparse_query={42: 0.7, 137: 0.5}, # optional; dict[int, float]
    top_k=10,
    vector_weight=0.5,                # optional, 0.5 when not set; 0 turns a query off
    text_weight=0.5,
    sparse_weight=0.5,
    text_field="text",                # metadata field for BM25
    filter_expression="",
    return_metadata=True,
)
```

Any combination of `query_vector`, `text_query`, and `sparse_query` may be provided. See [hybrid search](../features/hybrid-search.md) for the weighting behaviour.

## Server-side bulk import

For large-scale loads, the server can read a float32 NumPy file (`.npy`) directly from S3/MinIO — much faster than streaming bytes over gRPC. Row `r` gets the id `r + 1`:

```python
import_id = client.bulk_import("my_collection", source_uri="s3://my-bucket/embeddings.npy")

status = client.wait_for_import(import_id, poll_interval=2.0, timeout=3600.0)
# status["state"] -> 2 (COMPLETED) on success; see ImportState below
```

Polling and cancellation:

```python
status = client.get_import_status(import_id)
# keys: import_id, state, total_vectors, imported_vectors,
#       progress_percent, error_message, elapsed_seconds, segments_created

client.cancel_import(import_id)      # -> True if accepted
```

`ImportState` integer values (module constant):

| Value | Meaning |
|-------|---------|
| 0 | PENDING |
| 1 | RUNNING |
| 2 | COMPLETED |
| 3 | FAILED |
| 4 | CANCELLED |

In a cluster, a server-side import needs a collection with one shard (the default). See [bulk import](bulk-import.md#server-side-bulk-import).

For client-side imports (Parquet, NumPy, pandas, CSV, h5ad) that go over the gRPC insert path, see [bulk import](bulk-import.md).

## Errors

The SDK does not wrap errors — it re-raises `grpc.RpcError` directly. Check `.code()` for the gRPC status:

```python
import grpc

try:
    client.drop_collection("nope")
except grpc.RpcError as e:
    if e.code() == grpc.StatusCode.NOT_FOUND:
        pass                          # collection didn't exist
    elif e.code() == grpc.StatusCode.UNAUTHENTICATED:
        raise                         # missing or unknown API key
    elif e.code() == grpc.StatusCode.PERMISSION_DENIED:
        raise                         # RBAC rejection
    else:
        raise
```

## See also

- [Bulk import](bulk-import.md) — client-side importers for Parquet / NumPy / pandas / h5ad
- [Examples](examples.md)
- [`clients/python/gvdb/client.py`](https://github.com/JonathanBerhe/gvdb/blob/main/clients/python/gvdb/client.py) — authoritative source

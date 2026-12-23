# Per-vector TTL

Attach a time-to-live to individual vectors. Searches skip expired vectors, and background tasks remove them from memory and from the disk.

## Why

- **Session data**, **chat history**, **cache entries** that should auto-expire
- **Regulatory retention** windows
- **A/B embeddings** that age out after an experiment

## Write with TTL

Pass a per-vector `ttl_seconds` list to `insert`, `upsert` or `stream_insert`. An upsert replaces the whole record, so an upsert without a TTL removes the old one. The TTL is a **relative duration** (seconds from now) — a value of `0` means "no expiration":

```python
from gvdb import GVDBClient

client = GVDBClient("localhost:50051")
client.create_collection("sessions", dimension=384)

client.insert(
    "sessions",
    ids=[1, 2, 3],
    vectors=[[0.1]*384, [0.2]*384, [0.3]*384],
    ttl_seconds=[3600, 3600, 0],   # first two expire in 1 hour; third never
)
```

## Query-time filtering

Expired vectors are **atomically excluded** from every search — no stale results, even before the sweep runs:

```python
results = client.search("sessions", query_vector=[0.1]*384, top_k=10)
# Only non-expired vectors returned
```

## Background sweep

A background thread in each `gvdb-single-node` and `gvdb-data-node` process scans the growing segments and permanently removes expired vectors. The sweep runs every 30 seconds (`Segment::kTTLSweepIntervalSeconds` in [`src/storage/segment/segment.h`](https://github.com/JonathanBerhe/gvdb/blob/main/src/storage/segment/segment.h)).

The expired vectors of a sealed segment stay in memory and on the disk, but no request returns them. When more than 20% of the vectors of the segment are old, the server [builds the segment again](persistence.md) without them.

## Guarantees

- **Atomic insert + TTL**: the expiry time is in the same record of the [write-ahead log](persistence.md#write-ahead-log) as the vector.
- **Restart-safe**: expiry times survive a flush and a restart.
- **No double-delete**: the sweep is idempotent.

## See also

- [Client API — insert](../python-sdk/client.md#insert)

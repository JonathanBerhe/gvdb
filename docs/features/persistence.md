# Persistence

GVDB survives restarts without data loss. Every insert is journaled, segments flush to disk, and a restart loads the saved vectors and indexes.

## Segment lifecycle

```
GROWING  →  SEALING  →  SEALED  →  FLUSHED
```

| State | Description |
|-------|-------------|
| `GROWING` | Accepts inserts. Backed by a memtable and WAL. |
| `SEALING` | No more inserts; index build is in progress. |
| `SEALED` | Index built, in memory. Queryable. |
| `FLUSHED` | Persisted to disk (and optionally [tiered storage](tiered-storage.md)). |

A collection has **one growing segment per shard** at a time; auto-seal rotates it when the size threshold is hit.

Search, range search and hybrid search look in every segment of the collection: the sealed segments and the growing segment that replaced them. On a data node, a shard query also looks in every segment of the collection and keeps the vectors of its shard.

Only a `GROWING` segment can change. An upsert, a delete or a metadata update of a vector in a sealed or flushed segment fails with `FAILED_PRECONDITION`. An upsert that fails this way writes nothing of its request.

## Write-ahead log

- **16 MB buffer**, fsync every **1 s** by default.
- Every insert, upsert, update, delete, and TTL assignment is written to the WAL before returning.
- On startup, the WAL is replayed into the memtable before the node accepts traffic.

## Recovery on startup

1. Load the segment manifest (local or from object storage).
2. For each sealed segment: load the vectors and the saved index (`index.faiss`).
3. Replay the WAL into the growing segment's memtable.
4. Announce readiness.

If the index file is missing, is damaged or does not fit the vectors, the node builds the index again from the vectors. If a file exists but the node cannot use it, the log has a warning with the reason.

## Replication

- Data nodes replicate segments over gRPC (`ReplicateSegment` RPC).
- The coordinator auto-replicates under-replicated shards.
- Read repair runs in the background to fix divergence after failures.

## Flushing manually

In the rare cases where you want to force a flush:

```python
client.flush("my_collection")
```

This seals the current growing segment and blocks until it reaches `FLUSHED`.

## Further reading

- [Tiered storage](tiered-storage.md) for S3/MinIO offload

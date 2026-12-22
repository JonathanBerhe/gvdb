# Persistence

GVDB survives restarts without data loss. Each write is in a log on disk before the server confirms it, full segments flush to disk, and a restart loads both.

## Segment lifecycle

```
GROWING  →  SEALING  →  SEALED  →  FLUSHED
```

| State | Description |
|-------|-------------|
| `GROWING` | Accepts writes. In memory, with a write-ahead log on disk. |
| `SEALING` | No more inserts; index build is in progress. |
| `SEALED` | Index built, in memory. Queryable. |
| `FLUSHED` | Persisted to disk (and optionally [tiered storage](tiered-storage.md)). |

A collection has **one growing segment per shard** at a time; auto-seal rotates it when the size threshold is hit.

Search, range search and hybrid search look in every segment of the collection: the sealed segments and the growing segment that replaced them. On a data node, a shard query also looks in every segment of the collection and keeps the vectors of its shard.

Only a `GROWING` segment can change. An upsert, a delete or a metadata update of a vector in a sealed or flushed segment fails with `FAILED_PRECONDITION`. An upsert that fails this way writes nothing of its request.

## Write-ahead log

Each growing segment has a log file, `<data-dir>/segments/segment_<id>/wal.log`. It holds every change of the segment: inserts, upserts, metadata updates, deletes, expiry times, and the deletes of the TTL sweep.

- The server writes a change to the log before it changes the segment and before it confirms the write. If the log cannot take the change, for example because the disk is full, the request fails and nothing changes.
- The end of the process loses no confirmed write, also when the process ends with `SIGKILL`.
- The server syncs the logs to the disk every second. A power loss or a crash of the machine can lose the confirmed writes of the last second.
- If the same vectors change many times, the log becomes larger than the segment. When a log is larger than 64 MB and doubled in size, the server writes it again from the current content of the segment.
- A flush saves the segment and then deletes its log.

The log is on the local disk only, also with [tiered storage](tiered-storage.md). A node that loses its local disk loses its growing segments.

## Recovery on startup

A single node or a data node does these steps before it accepts traffic:

1. For each flushed segment, load the vectors and the saved index (`index.faiss`).
2. For each growing segment, make the segment again from its log. The segment then accepts writes again.
3. With tiered storage, read the manifest of the segments in object storage.

If the index file is missing, is damaged or does not fit the vectors, the node builds the index again from the vectors. If a file exists but the node cannot use it, the log of the server has a warning with the reason.

A crash can cut the last record of a write-ahead log. The node then uses all records before it, writes a warning, and moves the rest of the file to `wal.log.cut`.

## Replication

- The coordinator copies a segment from one data node to another one over gRPC (`GetSegment` and `ReplicateSegment` RPCs). The segment travels in parts of 1 MB, so its size has no limit from gRPC, and the coordinator holds one part at a time.
- If a copy stops before the last part, the target node discards the parts that it received. The coordinator stops a copy after 10 minutes.
- The coordinator auto-replicates under-replicated shards.
- Read repair runs in the background to fix divergence after failures.

## Further reading

- [Tiered storage](tiered-storage.md) for S3/MinIO offload

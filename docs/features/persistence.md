# Persistence

GVDB survives restarts without data loss. Each write is in a log on disk before the server confirms it, full segments flush to disk, and a restart loads both.

## Segment lifecycle

```
GROWING  →  SEALING  →  SEALED  →  FLUSHED
```

| State | Description |
|-------|-------------|
| `GROWING` | Accepts new vectors. In memory, with a write-ahead log on disk. |
| `SEALING` | No new vectors. The index build runs, and searches scan the vectors. |
| `SEALED` | Index built, in memory. Queryable. |
| `FLUSHED` | Persisted to disk (and optionally [tiered storage](tiered-storage.md)). |

Each segment holds the vectors of one shard. A shard has **one growing segment** for its writes. When a write does not fit any more, the shard gets a new growing segment, and the full one waits for its index.

The server builds one index at a time in the background, and writes do not wait for it. Until its index is ready, a full segment stays in memory and in its log, and searches scan its vectors. The results are complete, but each segment that waits makes the searches of its collection slower.

If writes come faster than the builds, the segments that wait pile up. From four of them in one collection, inserts and upserts into that collection slow down to the speed of the builds. Each request then waits up to 5 seconds before it starts, and it does not fail. The log of the server shows a warning. To load data faster, use more CPU cores, or an index type with a faster build.

When the server stops, it ends the build that runs. The other full segments get their index after the next start.

Search, range search and hybrid search look in every segment of the collection: the sealed segments and the growing segment that replaced them. On a data node, a shard query looks in every segment of its shard.

Only a `GROWING` segment takes new vectors. In every state, you can delete a vector of the segment, replace it with an upsert, and update its metadata.

The index of a sealed segment does not change. The segment keeps a list of the deleted and replaced vectors, and searches skip them. It keeps the new values next to the index, and searches scan them. Thus a sealed segment with many new values has slower searches. The old vectors stay in memory and in the files of the segment until the server builds the segment again.

The server builds a flushed segment again when more than 20% of its vectors are old. A vector is old if a change deleted or replaced it, or if it expired. The new segment has only the current vectors and a new index.

- The server looks for such segments every 30 seconds. It builds one segment at a time, and only when no full segment waits for its index.
- Searches and changes go on during the build. Until the end of the build, the old and the new segment are both in memory.
- If the build fails, the server keeps the old segment and tries again after 10 minutes. The end of the process during the build loses no confirmed write.
- Each data node does this for its own copies, so the coordinator does not have to copy the segment again.

## Write-ahead log

Each growing segment has a log file, `<data-dir>/segments/segment_<id>/wal.log`. It holds every change of the segment: inserts, upserts, metadata updates, deletes, expiry times, and the deletes of the TTL sweep.

- The server writes a change to the log before it changes the segment and before it confirms the write. If the log cannot take the change, for example because the disk is full, the request fails and nothing changes.
- The end of the process loses no confirmed write, also when the process ends with `SIGKILL`.
- The server syncs the logs to the disk every second, and one last time when it stops after a `SIGTERM` or `SIGINT`. A power loss or a crash of the machine can lose the confirmed writes of the last second.
- If the same vectors change many times, the log becomes larger than the segment. When a log is larger than 64 MB and doubled in size, the server writes it again from the current content of the segment.
- A flush saves the segment and then deletes its log.

A flushed segment that changes has the file `changes.log` next to its other files. It holds only the changes after the seal, and the rules above are the same for it. A flush of a segment that already has such changes writes this file too. When the server builds the segment again, it puts the changes into the new files.

The write-ahead log is on the local disk only, also with [tiered storage](tiered-storage.md). A node that loses its local disk loses its growing segments. The object store gets the changes of a flushed segment after about 30 seconds.

## Recovery on startup

A single node or a data node does these steps before it accepts traffic:

1. For each flushed segment, load the vectors, the saved index (`index.faiss`) and the later changes (`changes.log`).
2. For each growing segment, make the segment again from its log. The segment then accepts writes again.
3. With tiered storage, read the manifest of the segments in object storage.

If the index file is missing, is damaged or does not fit the vectors, the node builds the index again from the vectors. If a file exists but the node cannot use it, the log of the server has a warning with the reason.

If the node cannot build the index, the segment takes no new vectors, and each search scans its vectors. The results are correct, but the search is slower. The log of the server has a warning, and the next start of the node builds the index again. The same rule applies to a copy from another node and to a restored segment.

A crash can cut the last record of a write-ahead log. The node then uses all records before it, writes a warning, and moves the rest of the file to `wal.log.cut` or `changes.log.cut`.

## Replication

- The coordinator copies a segment from one data node to another one over gRPC (`GetSegment` and `ReplicateSegment` RPCs). The segment travels in parts of 1 MB, so its size has no limit from gRPC, and the coordinator holds one part at a time.
- If a copy stops before the last part, the target node discards the parts that it received. The coordinator stops a copy after 10 minutes.
- A write goes to the primary node of its shard only. The replicas get it with the next repair.
- When a segment of the primary gets its index, each replica gets a copy again, and it builds its own index for this copy.
- If a shard has too few replicas, the coordinator copies all segments of the shard to the data node with the fewest shards. This node becomes a replica when it has every collection of the shard.
- A segment that a data node makes itself, for example because the last one is full, gets a random 64-bit ID. Thus two data nodes never use the same ID, and a copy never replaces a segment of another shard.
- Each change gives a segment a greater version, and a copy has the version of its source. The version contains the time of the change, so the coordinator knows which of two copies is newer. The versions are in the logs and the flushed files, so a restart keeps them.
- Every 30 seconds, the coordinator compares the versions on the primary node with the versions on each replica (read repair). It copies each segment that a replica does not have or that has another version there. The new copy replaces the old one, and searches that run at that moment finish on the old one.
- If a segment and its copy on the replica both have an index, the primary node sends only the changes that the copy misses. The replica makes all of them or none, and it keeps its index.
- The primary node sends the whole segment when it does not know the version of the copy. This happens in three cases:
    - The copy has changes that the primary node never had.
    - The copy is from before the last rebuild of the segment on the primary node.
    - The primary node made copies with 16 later versions, or it restarted.
- A repair, or a check for missing replicas, starts no copy for another shard after 5 seconds. The next pass of the health check goes on with that shard.
- A node refuses a copy of a shard when it is the primary node of that shard, so a late copy cannot remove new writes.
- If a replica has a segment that the primary node does not have, the repair does not delete it. The log of the coordinator has a warning. Only a segment with lost writes is different (see below).

### Lost writes

If a primary node fails, the writes that no replica has are lost. The failed node can still have them on its disk. When it comes back, these old values must not replace newer ones. So the coordinator deletes each segment that has only lost writes, before the node becomes a replica again. The log of the coordinator has a warning with the number of vectors.

A segment has only lost writes if its first change came in the time between these two moments:

- The latest change that a healthy replica had when the node failed, but at most 10 minutes before the failover.
- The moment when the new primary node took over.

A segment from before that time stays, because it can be the only good copy. A shard keeps the times of its last 8 failovers.

### Leftover segments

A data node can have segments that it does not need any more. This happens after a rebalance, after a copy that failed, and when a node comes back after a failure. Every 30 seconds, the coordinator asks each data node for its segments and deletes the leftover ones:

- The segments of a dropped collection.
- The segments of a shard that other nodes have now. The shard must have all its replicas. The primary node must have the same segment, or the segment must have only [lost writes](#lost-writes).

The coordinator waits 60 seconds before it deletes a segment, because a search can still read it. If the primary node does not have the segment and its writes are not lost ones, the data stays, because it can be the only copy. The log of the coordinator then has a warning. The coordinator also keeps the segments of a collection that it does not know. This can happen when the coordinators lose their data. A new collection never gets the ID of such a collection.

## Further reading

- [Tiered storage](tiered-storage.md) for S3/MinIO offload

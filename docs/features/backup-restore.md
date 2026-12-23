# Backup and Restore

GVDB takes consistent point-in-time backups of a collection and restores
them into the same or a different cluster. Single-shard, multi-shard,
and operator-driven flows all use the same on-disk format.

## When to use it

- **Disaster recovery.** Restore a collection after a region outage or
  an operator mistake.
- **Cross-cluster migration.** Copy a collection from staging into prod
  or onto a freshly-rebuilt cluster.
- **Compliance snapshots.** Retain a tamper-evident copy of the
  collection on object storage.

The point-in-time semantics are **per shard**: the backup has all of a
write to a shard, or nothing of it. Writes to a shard wait while the node
copies the segments of that shard that can still change. They do not wait
for the upload. Reads continue throughout.

## Architecture in one paragraph

A backup is a fan-out: the coordinator calls `BackupShard` on the primary
of each shard, and that node uploads the segments of the shard to the
target object store. Once every shard succeeds, the coordinator writes a
top-level
`backup.manifest.json` that ties the per-shard manifests together. A
restore is the inverse: read the top manifest, drop-and-recreate the
target collection from the recorded metadata, then dispatch
`RestoreShard` to each primary.

Each segment holds the vectors of one shard, so the backup of a shard
contains only the segments of that shard. The shards can thus go to
other nodes than before, and a single node can restore the backup of a
cluster.

A restored segment is a write to its shard, so only the primary of the
shard takes it. If the primary of a shard moves to another node during the
restore, the restore fails and the target collection holds only a part of
the vectors. Start the restore again in overwrite mode.

The top-level manifest is written **last**. A backup that crashes
mid-flight leaves orphan segment objects but no manifest, so a restore
that can't find the top manifest treats the backup as nonexistent.

## Backup targets

`BackupTarget` is a `oneof` of two shapes:

```text
target:
  s3:
    bucket: gvdb-backups
    prefix: prod          # optional; final layout is <prefix>/backups/<id>/...
# or
  local:
    path: /var/lib/gvdb/backups   # must lie under storage.local_backup_dir
```

- **S3 / MinIO.** The cluster's data-nodes and coordinator must be
  configured with credentials for the bucket (typically via IRSA /
  Workload Identity). The operator does not transport credentials in
  the CR.
- **Local filesystem.** A path on a PVC mounted by the data-node pods.
  Must lie under the server-side allowlist root
  (`storage.local_backup_dir` in the YAML config); paths that escape
  it are rejected.

## Operator-driven flow (GVDBBackup / GVDBRestore)

The operator handles dialing, polling, and status plumbing.

The operator calls the proxy of a `GVDBCluster`. Such a cluster has no
settings for an object store yet, so only a local target works, and only with
one coordinator and one data node. See [Backup a collection](../operations/deploy-operator.md#backup-a-collection).
The examples with `s3` below need a server with an object store.

```yaml
apiVersion: gvdb.io/v1alpha1
kind: GVDBBackup
metadata:
  name: products-nightly
  namespace: default
spec:
  clusterRef:
    name: gvdb-prod
  collection: products
  target:
    s3:
      bucket: gvdb-backups
      prefix: prod
```

Apply it (`kubectl apply -f ...`); the operator starts the backup,
polls `GetBackupStatus` every 5 s, and lands a Kubernetes status:

```text
NAME              PHASE      COLLECTION  SHARDS  SIZE         AGE
products-nightly  Completed  products    4       2147483648   42s
```

To restore, point a `GVDBRestore` at the produced backup CR:

```yaml
apiVersion: gvdb.io/v1alpha1
kind: GVDBRestore
metadata:
  name: products-restore
spec:
  clusterRef:
    name: gvdb-prod
  fromBackupRef:
    name: products-nightly
  targetCollection: products
  mode: NewCollection     # or "Overwrite" to drop-and-recreate
```

For DR scenarios where the backup was taken in a different cluster (so
there's no `GVDBBackup` CR to reference), set the source explicitly:

```yaml
spec:
  clusterRef:
    name: gvdb-prod-dr
  target:
    s3:
      bucket: gvdb-backups
      prefix: prod
  backupID: bk-20260101T000000Z-abc123
  targetCollection: products
  mode: Overwrite
```

## Direct gRPC flow

When you don't have the operator, call the proxy directly:

```python
from gvdb.proto import vectordb_pb2 as pb

# Start
resp = client.BackupCollection(pb.BackupCollectionRequest(
    collection_name="products",
    target=pb.BackupTarget(s3=pb.S3Target(bucket="gvdb-backups", prefix="prod")),
))
backup_id = resp.backup_id

# Poll
while True:
    s = client.GetBackupStatus(pb.GetBackupStatusRequest(backup_id=backup_id))
    if s.state in (pb.BACKUP_COMPLETED, pb.BACKUP_FAILED, pb.BACKUP_CANCELLED):
        break
    time.sleep(1)
print(s.state, s.manifest_uri)
```

The proxy forwards admin RPCs to the coordinator, which fans out per
shard. Single-node binaries skip the fan-out and run the backup
in-process against the local segment store.

## Permissions

| Role | BACKUP | RESTORE |
|------|:------:|:-------:|
| `admin` | yes | yes |
| `collection_admin` | yes | no |
| `readwrite` | yes | no |
| `readonly` | no | no |

`RESTORE` is gated like `CREATE_COLLECTION` / `DROP_COLLECTION`
(admin-only), because every restore either creates or replaces a
collection.

## What is and isn't captured

| | Captured |
|---|---|
| Vectors + IDs | yes |
| Per-vector metadata | yes |
| Sparse vectors | yes |
| TTL expiry timestamps | yes |
| Collection metadata (dimension, metric, index type, shard count, replication factor) | yes |
| Indexes (`index.faiss`) | yes, copied as-is for sealed segments. A restore builds the index again from the vectors. |
| GROWING segment state | yes, as a copy that the node makes while no write to the shard runs |
| Coordinator metadata for collections **other** than the one being backed up | no |
| Raft state / cluster topology | no |
| API keys / RBAC config | no |

## Operating notes

- **Writes wait for a short time, one shard at a time.** The node waits for
  the running writes to the shard, and then copies the growing segments of
  the shard to `<data_dir>/tmp/backup`. New writes to the shard wait until
  this copy is complete. The files of a flushed segment do not change, so the
  node uploads them without a copy. It copies only the file with the later
  changes of the segment.
- **A long write can stop a backup.** If a write to the shard still runs
  after 20 seconds, the backup fails and writes continue. Start the backup
  again.
- **A restore needs enough data nodes.** The new collection has the
  replication factor of the backup. If the cluster has fewer data nodes
  that are ready, the restore fails with `FAILED_PRECONDITION`. It then
  keeps an existing collection, also with `overwrite`.
- **Crash-safety across coordinator restart is best-effort.** The
  multi-shard job state lives in the memory of the leading coordinator; if
  it stops, or if another coordinator becomes the leader mid-backup, the
  operator marks the CR `Failed` (status RPC returns NotFound). It does not
  start the backup again. Create a new `GVDBBackup` for that.
  Partial uploads under the target prefix are cleaned up on failure.

## Non-goals (today)

- **Incremental backups.** Each backup is a full backup.
- **Retention.** GVDB and the operator do not delete old backups. To
  delete them, use a lifecycle rule of the bucket.
- **WAL-based PITR.** Backups are point-in-time snapshots, not
  log-based PITR.
- **Client-side encryption.** Rely on S3 SSE / MinIO encrypt-at-rest.
- **In-place restore over a live collection.** `Overwrite` mode is
  implemented as drop + create; in-flight writes during the window
  return `NotFound` and retry.

## Testing

```bash
# C++ unit and integration tests for backup and restore
make test                                              # all tests
ctest --preset dev -R '[Bb]ackup|[Rr]estore|WriteGate'

# Coordinator fan-out cases of cluster_tests
ctest --preset dev -R '^cluster_tests:.*(Distributed|two-shard backup)'

# Operator envtest controllers
cd operator && make test
```

## Further reading

- [Persistence](persistence.md): segment lifecycle backups rely on
- [Tiered storage](tiered-storage.md): same `IObjectStore` abstraction
- [RBAC](rbac.md): permission model for `BACKUP` / `RESTORE`

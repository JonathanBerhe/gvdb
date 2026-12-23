# Monitoring

Every GVDB program exports Prometheus metrics and answers a health check. The repository has a dashboard for Grafana.

## Prometheus metrics

Each program has a `/metrics` endpoint on its own port:

| Program | Port | Notes |
|----------|------|-------|
| single node | `9090` | Change it with `server.metrics_port` in the configuration file |
| coordinator | `9090 + node_id` (e.g. `9091` for `node_id=1`) | Per-replica; HA Raft cluster has one port per coordinator |
| proxy | `9050` | Fixed |
| data-node | `9100 + (node_id - 100)` (e.g. `9101` for `node_id=101`) | Per-replica |
| query-node | `9200 + (node_id - 200)` (e.g. `9201` for `node_id=201`) | Per-replica |

```bash
curl http://<node>:9091/metrics      # coordinator-0
curl http://<node>:9050/metrics      # proxy
```

A metric appears in the output after its first value. For example, `gvdb_rebalance_moves_total` is not there before the first shard moves.

### Requests

Every program counts each call of the [client API](https://github.com/JonathanBerhe/gvdb/blob/main/proto/vectordb.proto) that it answers, also a call that it refuses:

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `gvdb_requests_total` | Counter | `operation`, `collection`, `status` | Calls |
| `gvdb_request_duration_seconds` | Histogram | `operation`, `collection` | Time of a call. The time of a stream insert includes the time that the client needs to send it. |
| `gvdb_request_items` | Histogram | `operation` | Vectors in one insert or upsert, or IDs in one get or delete. For a stream insert, the vectors that it wrote. |
| `gvdb_vectors_written_total` | Counter | `collection` | Vectors that inserts and upserts wrote. The single node and the data nodes export it. Bulk imports do not count. |

The labels have these values:

- `operation` is the name of the method, for example `Insert`, `StreamInsert`, `Upsert`, `Search`, `RangeSearch`, `HybridSearch`, `Get` or `ListVectors`.
- `status` is the name of the gRPC status code, for example `OK`, `INVALID_ARGUMENT` or `UNAVAILABLE`.
- `collection` is the name in the request. It is empty for a call that names no collection, for a call without permission, and when the status is `NOT_FOUND`.

In a cluster, the proxy counts the request of the client. It then sends calls of the same API to the other programs, and these count them again. A write is one call for each shard that it changes. Do not add up the programs: use the `job` label of Prometheus to choose the proxy for the traffic of the clients.

### Data and index builds

| Metric | Type | Labels | Program | Meaning |
|--------|------|--------|---------|---------|
| `gvdb_collection_count` | Gauge | | Single node, coordinator | Number of collections |
| `gvdb_vector_count` | Gauge | `collection` | Single node, coordinator | Number of vectors. In a cluster, it can be 10 seconds old, because it comes from the heartbeats of the data nodes. |
| `gvdb_index_builds_pending` | Gauge | | Single node, data node | Full segments that wait for their index, with the one that the server builds now. When four segments of one collection wait, its [writes slow down](../features/persistence.md#segment-lifecycle). |
| `gvdb_tiered_upload_failed_pending` | Gauge | | Single node, data node | Segments whose upload to the object store failed. The server tries these uploads again. |

Only the coordinator that is the leader exports the number of collections and vectors.

### Cluster

| Metric | Type | Labels | Program | Meaning |
|--------|------|--------|---------|---------|
| `gvdb_rebalance_moves_total` | Counter | | Coordinator | Shards that moved to another data node, for the balance or because their node stops |
| `gvdb_rebalance_failures_total` | Counter | | Coordinator | Rebalances that ended with an error |
| `gvdb_read_attempts` | Histogram | `operation` | Proxy, query node | Nodes that one read tried |
| `gvdb_read_replica_fallback_total` | Counter | `operation`, `reason` | Proxy, query node | Reads that failed on their first node and worked on another one |
| `gvdb_read_exhausted_replicas_total` | Counter | `operation` | Proxy, query node | Reads that failed on every node |

## Prometheus Operator (PodMonitor / ServiceMonitor)

The Helm chart renders Prometheus Operator resources for every workload — opt-in via `metrics.serviceMonitor.enabled=true`:

```yaml
metrics:
  serviceMonitor:
    enabled: true
    additionalLabels:
      release: kube-prometheus-stack    # match your Prometheus's selector
    interval: 30s
```

Because each StatefulSet replica binds metrics on an ordinal-derived port (see the table above), the chart uses **PodMonitor** for coordinator, data-node, and query-node, with relabel rules that rewrite `__address__` to `<pod_ip>:<derived_port>`. The proxy uses **ServiceMonitor** (fixed port). All four resources land in the release namespace by default; override via `metrics.serviceMonitor.namespace`.

See [the `metrics` values of the Helm chart](deploy-helm.md#metrics-prometheus-operator) for the full reference.

## Grafana dashboards

GVDB ships a Grafana dashboard that follows the RED method: **R**ate, **E**rrors and **D**uration. For local development, `make monitoring-up` starts Prometheus and Grafana with the dashboard provisioned (`deploy/monitoring/`). For Kubernetes, import [`deploy/monitoring/gvdb-dashboard.json`](https://github.com/JonathanBerhe/gvdb/blob/main/deploy/monitoring/gvdb-dashboard.json).

The dashboard has these rows:

- Request rates: requests per second for writes, searches, reads by ID and deletes
- Error rates: share of the writes and searches that succeeded, and errors per second with their status
- Latency: p50, p95 and p99 of writes and searches, and p99 of the other requests
- System health: collections, vectors for each collection, written vectors per second, and segments that wait for their index

The first three rows show the requests of one program. Choose its scrape job in the `Program` list at the top of the dashboard. For a cluster, choose the proxy.

## Health check

Every node implements the `HealthCheck` gRPC method on its main port. From a client:

```python
from gvdb import GVDBClient
GVDBClient("localhost:50051").health_check()
```

The readiness and liveness probes of the Helm chart do not call this method. They open a TCP connection to the gRPC port.

## Audit logging

Structured JSON audit logs for every non-public RPC. Enable in config:

```yaml
logging:
  audit:
    enabled: true
    file_path: /var/log/gvdb/audit.jsonl
    max_file_size_mb: 100
    max_files: 10
```

Each line records `timestamp`, `api_key_id`, `operation`, `collection`, `status`, `grpc_code`, `latency_ms`, `item_count`. See [RBAC](../features/rbac.md#audit-logging).

## Tracing

OpenTelemetry distributed tracing is planned.

## See also

- [Security](security.md) — audit logging details
- [Configuration](configuration.md) — metrics and logging options

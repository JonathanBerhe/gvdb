# Monitoring

Every GVDB program exports Prometheus metrics and answers a health check. The repository has a dashboard for Grafana.

## Prometheus metrics

Each program has a `/metrics` endpoint on its own port:

| Program | Port | Notes |
|----------|------|-------|
| single node | `9090` | |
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

The single node, the data nodes and the query nodes export these metrics for the requests that they answer. `status` is `success` or `error`.

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `gvdb_insert_requests_total` | Counter | `collection`, `status` | Inserts. Each message of a stream insert counts as one. |
| `gvdb_insert_vectors_total` | Counter | `collection` | Vectors that inserts added |
| `gvdb_insert_batch_size` | Histogram | | Vectors in one insert, or in one whole stream insert |
| `gvdb_insert_duration_seconds` | Histogram | `collection` | Time of an insert. For a stream insert, `collection` is `stream`. |
| `gvdb_search_requests_total` | Counter | `collection`, `status` | Searches |
| `gvdb_search_duration_seconds` | Histogram | `collection` | Time of a search |
| `gvdb_get_requests_total` | Counter | `collection`, `status` | Requests for vectors by ID |
| `gvdb_get_duration_seconds` | Histogram | `collection` | Time of such a request |
| `gvdb_delete_requests_total` | Counter | `collection`, `status` | Deletes |
| `gvdb_delete_duration_seconds` | Histogram | `collection` | Time of a delete |
| `gvdb_update_metadata_requests_total` | Counter | `collection`, `status` | Changes of the metadata of a vector |
| `gvdb_update_metadata_duration_seconds` | Histogram | `collection` | Time of such a change |

In a cluster, the proxy sends each part of a write to the data node of its shard. Each data node then counts its part as one request.

Upserts, range searches, hybrid searches and lists of vectors have no metrics.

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

- Request rates: requests per second for inserts, searches, gets and deletes
- Error rates: share of the inserts and searches that succeeded, and errors per second
- Latency: p50, p95 and p99 of inserts and searches, and p99 of gets, deletes and metadata updates
- System health: collections, vectors for each collection, inserted vectors per second, and segments that wait for their index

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

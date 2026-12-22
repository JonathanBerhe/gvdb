# Configuration

Every GVDB binary reads a YAML config file. For the authoritative schema, see [`src/config/config.h`](https://github.com/JonathanBerhe/gvdb/blob/main/src/config/config.h). The struct field names are the YAML keys. The one exception is the `object_store_*` keys of `storage`: they fill [`storage::ObjectStoreConfig`](https://github.com/JonathanBerhe/gvdb/blob/main/src/storage/objstore/object_store_factory.h), and the field name drops the prefix (`object_store_bucket` sets `bucket`). `object_store_cache_size_mb` and `object_store_upload_threads` stay fields of the storage configuration. The `server.auth` and `logging.audit` sections fill structs of the auth module, in [`src/auth/rbac.h`](https://github.com/JonathanBerhe/gvdb/blob/main/src/auth/rbac.h) and [`src/auth/audit_logger.h`](https://github.com/JonathanBerhe/gvdb/blob/main/src/auth/audit_logger.h).

## Minimal YAML

```yaml
server:
  bind_address: "0.0.0.0"
  grpc_port: 50051

storage:
  data_dir: "/var/lib/gvdb"

logging:
  level: "info"
```

Run with `--config /etc/gvdb/config.yaml`. If the file does not load, for example because of a YAML syntax error or an invalid value, the program stops with "Failed to load config" and exit code 1.

## Full schema

```yaml
server:
  bind_address: "0.0.0.0"
  grpc_port: 50051
  metrics_port: 9090
  max_message_size_mb: 256
  max_concurrent_streams: 1000

  # The listener that clients connect to: the single node and the proxy.
  # The coordinator ignores this block.
  tls:
    enabled: false
    cert_path: ""
    key_path: ""
    ca_cert_path: ""          # for mutual TLS
    mutual_tls: false

  # API keys of the clients: the single node and the proxy check them.
  # The coordinator ignores this block.
  auth:
    enabled: false
    api_keys: []              # legacy: flat list, each key treated as admin

    roles:                    # RBAC — preferred over api_keys
      - key: "admin-key"
        role: admin           # admin | readwrite | readonly | collection_admin
        collections: ["*"]    # "*" = all collections

      - key: "reader-key"
        role: readonly
        collections: ["products", "reviews"]

storage:
  data_dir: "/tmp/gvdb"
  segment_max_size_mb: 512
  wal_buffer_size_mb: 64
  enable_compression: true
  compaction_threads: 4

  # Object store for tiered storage. Omit the block to disable.
  # See Features > Tiered storage for per-backend examples.
  object_store:
    type: ""                       # "s3" | "minio" | "gcs" | "filesystem"
    endpoint: ""                   # e.g. "http://minio:9000"; empty for real S3/GCS
    access_key: ""                 # S3/MinIO only
    secret_key: ""                 # S3/MinIO only
    bucket: ""                     # for "filesystem": the root directory
    region: "us-east-1"            # S3 only
    prefix: "gvdb"                 # object key prefix; a data node adds /node-<node id>
    use_ssl: true                  # S3/MinIO
    project: ""                    # GCS only; ADC usually supplies it
    credentials_path: ""           # GCS only; service-account JSON
    local_cache_size_mb: 256       # LRU cache for downloaded segments
    upload_threads: 2              # async upload concurrency

index:
  default_index_type: "HNSW"       # FLAT | HNSW | IVF_FLAT | IVF_PQ | IVF_SQ
                                    # | TURBOQUANT | IVF_TURBOQUANT | AUTO
  hnsw_m: 16
  hnsw_ef_construction: 200
  hnsw_ef_search: 100
  ivf_nlist: 100
  use_gpu: false

logging:
  level: "info"                     # trace | debug | info | warn | error
  console_enabled: true
  file_enabled: true
  file_path: "/tmp/gvdb/logs/gvdb.log"
  max_file_size_mb: 100
  max_files: 10

  audit:
    enabled: false
    file_path: "/tmp/gvdb/logs/audit.jsonl"
    max_file_size_mb: 100
    max_files: 10

consensus:
  node_id: 1
  single_node_mode: true
  peers: []                         # list of peer addresses for coordinator role
  election_timeout_ms: 5000
  heartbeat_interval_ms: 1000

# Mutual TLS between the cluster processes. The coordinator, the data node,
# the query node and the proxy require all three files. The single node
# ignores this block.
cluster:
  internal_tls:
    ca_cert_path: ""                # the CA that signs every cluster certificate
    cert_path: ""                   # the certificate of this process
    key_path: ""                    # its private key
```

A cluster process (`gvdb-coordinator`, `gvdb-data-node`, `gvdb-query-node` or `gvdb-proxy`) does not start without `cluster.internal_tls`. If a file is not set, cannot be read or is empty, the program stops with "Invalid internal TLS configuration" and exit code 1. See [Security](security.md#mutual-tls-between-cluster-processes).

## Default config shipped with the Helm chart

The Helm chart renders a ConfigMap with a subset of these keys — see [Deploy with Helm](deploy-helm.md). The chart's template is [`deploy/helm/gvdb/templates/configmap.yaml`](https://github.com/JonathanBerhe/gvdb/blob/main/deploy/helm/gvdb/templates/configmap.yaml). [`config.example.yaml`](https://github.com/JonathanBerhe/gvdb/blob/main/config.example.yaml) lists every key.

## Overriding in Helm deployments

The Helm chart doesn't expose `server.auth`, `server.tls`, or `storage.object_store_*` as values. Override by mounting a custom ConfigMap / Secret over the chart-rendered one, or by post-rendering Helm output.

Example — custom auth + TLS layered on top of the chart:

```yaml
# gvdb-config.yaml (mounted as ConfigMap, replaces chart-rendered config)
server:
  bind_address: "0.0.0.0"
  grpc_port: 50051
  tls:
    enabled: true
    cert_path: "/etc/gvdb/tls/server.crt"
    key_path: "/etc/gvdb/tls/server.key"
    mutual_tls: true
    ca_cert_path: "/etc/gvdb/tls/ca.crt"
  auth:
    enabled: true
    roles:
      - key: "admin-key"
        role: admin
        collections: ["*"]

storage:
  data_dir: "/data/gvdb"
  segment_max_size_mb: 512

index:
  default_index_type: "AUTO"

logging:
  level: "info"
  audit:
    enabled: true
```

## See also

- [Deploy with Helm](deploy-helm.md) — what the chart renders
- [Security](security.md) — TLS + auth + audit
- [CLI reference](../reference/cli.md) — flags that override config
- [Config reference](../reference/config.md) — condensed schema view

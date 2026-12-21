# Configuration

Every GVDB program reads a YAML file with `--config`. The file is optional: a key that it leaves out keeps its default.

A mistake in the file stops the program with "Failed to load config" and exit code 1. The message names the key. Examples of a mistake are a YAML syntax error, a key that GVDB does not know, a value of the wrong type and a value out of range.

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

Run with `--config /etc/gvdb/config.yaml`.

## All keys

The example file shows every key with its default value and says which programs use it:

```yaml
--8<-- "config.example.yaml"
```

The index type and its parameters belong to a collection, not to the server. Set them when you [create the collection](../features/vector-search.md).

A cluster process (`gvdb-coordinator`, `gvdb-data-node`, `gvdb-query-node` or `gvdb-proxy`) does not start without `cluster.internal_tls`. If a file is not set, cannot be read or is empty, the program stops with "Invalid internal TLS configuration" and exit code 1. See [Security](security.md#mutual-tls-between-cluster-processes).

## Default config shipped with the Helm chart

The Helm chart renders a ConfigMap with a subset of these keys. See [Deploy with Helm](deploy-helm.md). The template is [`deploy/helm/gvdb/templates/configmap.yaml`](https://github.com/JonathanBerhe/gvdb/blob/main/deploy/helm/gvdb/templates/configmap.yaml).

## Overriding in Helm deployments

The Helm chart doesn't expose `server.auth`, `server.tls`, or `storage.object_store_*` as values. Override by mounting a custom ConfigMap / Secret over the chart-rendered one, or by post-rendering Helm output.

Example — custom auth + TLS layered on top of the chart:

```yaml
# gvdb-config.yaml (mounted as ConfigMap, replaces chart-rendered config)
server:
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
  segment_max_size_mb: 512

logging:
  level: "info"
  audit:
    enabled: true
```

## See also

- [Deploy with Helm](deploy-helm.md) — what the chart renders
- [Security](security.md) — TLS + auth + audit
- [CLI reference](../reference/cli.md) — flags that override config
- [Config reference](../reference/config.md): the same keys on one page

# Security

GVDB supports **TLS** (optionally mutual), **API key authentication**, **RBAC**, and **structured audit logging**. Production deployments should enable all four.

!!! note
    Auth, TLS, and audit logging are configured in the **server-side YAML**, not as Helm values. The [Helm chart](deploy-helm.md) renders a ConfigMap — override it by mounting your own. See [Configuration](configuration.md) for the full schema.

## TLS

```yaml
server:
  tls:
    enabled: true
    cert_path: "/etc/gvdb/tls/server.crt"
    key_path: "/etc/gvdb/tls/server.key"
    ca_cert_path: "/etc/gvdb/tls/ca.crt"   # only needed if mutual_tls
    mutual_tls: true
```

`server.tls` applies to the listener that clients connect to: `gvdb-single-node` and `gvdb-proxy`. In a cluster, clients connect only to the proxy. The coordinator ignores `server.tls` and writes a warning to its log.

When `enabled` is true, `cert_path` and `key_path` must name readable, non-empty files. When `mutual_tls` is true, `ca_cert_path` must name one too. If a file is missing, `gvdb-single-node` and `gvdb-proxy` stop at startup with "Invalid TLS configuration" and exit code 1. They never fall back to plaintext.

Clients connect over an insecure channel by default. If the server uses TLS, set `tls=True` or pass `grpc.ssl_channel_credentials(...)`:

=== "Python"

    ```python
    import grpc
    from gvdb import GVDBClient

    # Use system root CAs
    client = GVDBClient("gvdb.example.com:50051", api_key="admin-key-abc123", tls=True)

    # Use a custom CA or mutual TLS
    with open("ca.crt", "rb") as f:
        creds = grpc.ssl_channel_credentials(root_certificates=f.read())
    client = GVDBClient(
        "gvdb.example.com:50051",
        api_key="admin-key-abc123",
        credentials=creds,
    )
    ```

## Mutual TLS between cluster processes

The processes of a cluster (the coordinators, the data nodes, the query nodes and the proxy) connect to each other with mutual TLS. In mutual TLS, the server and the client each show a certificate that one CA signed. Each process reads the files of its certificate from `cluster.internal_tls`:

```yaml
cluster:
  internal_tls:
    ca_cert_path: "/etc/gvdb/internal-tls/ca.crt"
    cert_path: "/etc/gvdb/internal-tls/tls.crt"
    key_path: "/etc/gvdb/internal-tls/tls.key"
```

The rules:

- A cluster process does not start without all three files. It stops with "Invalid internal TLS configuration" and exit code 1. No setting turns mutual TLS off.
- The coordinators, the data nodes and the query nodes accept only a client with a certificate that the cluster CA signed. A plaintext client or a client of another CA gets no answer.
- A client accepts only a server certificate that the cluster CA signed and that is valid for the host name of its target. So the certificate must list the DNS names that the processes use for each other.
- The coordinators use the same certificate for Raft (port 8300 by default). The Raft listener accepts only a coordinator with a certificate that the cluster CA signed, and a coordinator connects only to a Raft peer with such a certificate. A Raft connection does not check the host name of the peer, because NuRaft uses one TLS context for all peers. Every cluster process has a certificate of the cluster CA for the names of all cluster services, so a host name check would refuse no cluster process.
- Each process reads the three files again every 60 seconds. When cert-manager renews the certificate, new connections use the new files without a restart. This also applies to Raft.

The [Helm chart](deploy-helm.md#internal-certificate) and the [operator](deploy-operator.md#internal-certificate) issue this certificate with cert-manager and mount it in every pod. The operator reads it from the `<cluster>-internal-tls` Secret to call the coordinators.

## API keys

`gvdb-single-node` and `gvdb-proxy` check the API key of each client request. In a cluster, only the proxy checks keys, because the other processes accept only cluster processes. The coordinator ignores `server.auth` and writes a warning to its log. See [RBAC](../features/rbac.md#where-gvdb-checks-the-role).

A request without a valid key gets `UNAUTHENTICATED`, and a key whose role does not allow the request gets `PERMISSION_DENIED`. See [RBAC errors](../features/rbac.md#errors).

Two ways to declare keys:

### 1. RBAC via `server.auth.roles` (recommended)

```yaml
server:
  auth:
    enabled: true
    roles:
      - key: "admin-key-abc123"
        role: admin
        collections: ["*"]

      - key: "reader-key-def456"
        role: readonly
        collections: ["products", "reviews"]
```

### 2. Legacy `server.auth.api_keys` list

```yaml
server:
  auth:
    enabled: true
    api_keys:
      - "legacy-admin-1"
      - "legacy-admin-2"
```

Keys in this list are treated as `admin`. Migrate to `auth.roles` — legacy keys have no per-collection scoping.

### Passing the key from clients

=== "Python"

    ```python
    from gvdb import GVDBClient

    client = GVDBClient("gvdb.example.com:50051", api_key="admin-key-abc123", tls=True)
    ```

The client sends `authorization: Bearer <key>` as gRPC metadata.

## RBAC roles

| Role | Permissions |
|------|-------------|
| `admin` | All operations on all collections |
| `readwrite` | insert, search, get, delete, upsert, update on assigned collections |
| `readonly` | search, get, range_search, hybrid_search, list on assigned collections |
| `collection_admin` | All ops **except** create/drop on assigned collections |

`HealthCheck` and `GetStats` are always allowed without authentication.

See [RBAC](../features/rbac.md) for details.

## Audit logging

Every non-public RPC emits a structured JSON line when enabled:

```yaml
logging:
  audit:
    enabled: true
    file_path: "/var/log/gvdb/audit.jsonl"
    max_file_size_mb: 100
    max_files: 10
```

Each entry contains `timestamp`, `api_key_id`, `operation`, `collection`, `status`, `grpc_code`, `latency_ms`, `item_count`. The audit logger flushes synchronously — audit events must not be dropped.

## Secrets management

- **Kubernetes**: keep API keys and TLS material in `Secret` resources, mount into pods, reference via env or file paths.
- **Docker**: use Docker secrets, mounted volumes, or env files with restricted permissions.
- **Never** commit API keys or TLS private keys to git.

## Network isolation

The Helm chart ships per-workload `NetworkPolicy` templates that allow only the gRPC, Raft, and metrics traffic the chart documents, plus DNS egress to kube-system CoreDNS. Default off — enable in production:

```yaml
networkPolicy:
  enabled: true
  proxy:
    clientCIDRs: ["10.0.0.0/8"]   # VPC-only; empty list blocks ALL external traffic
```

Requires a CNI that enforces NetworkPolicy (kindnet 0.20+, Calico, Cilium, EKS VPC CNI with NP enabled, GKE NetworkPolicy add-on, AKS Calico, etc.). Override `networkPolicy.dns.*` if your cluster lacks the K8s 1.22+ automatic kube-system namespace label or runs CoreDNS elsewhere. See [Deploy with Helm — `networkPolicy`](deploy-helm.md#networkpolicy) for the full values reference.

For multi-tenant setups, combine the chart's NetworkPolicy with RBAC collection scoping and per-tenant API keys.

## Multi-tenancy

Phase 1 (`tenant_id` on collection metadata, RBAC restricted to a tenant's collections) is in progress.

## See also

- [RBAC feature](../features/rbac.md)
- [Configuration](configuration.md) — full YAML schema
- [Monitoring](monitoring.md) — audit log details
